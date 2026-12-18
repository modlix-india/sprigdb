package io.sprigdb.jdbc;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

/**
 * One connection on the native protocol: frames, the login, and requests routed by channel and request id.
 *
 * <p>The socket path is shared by up to {@code sessionsPerSocket} sessions (SE2499), so it is kept short (SE2504):
 * frames written by several threads at once go out in one socket write (the first writer writes for the others while
 * they return); the reader thread hands each answer frame to its request's {@link Pending} and wakes the waiting thread
 * once per read from the socket, not once per frame; a result is credited once half the window is read, as the Rust
 * driver does, so a small result costs no extra frame.
 */
public final class NativeConnection implements AutoCloseable {
    static final int HELLO = 1, WELCOME = 2, AUTH_START = 3, AUTH_CHALLENGE = 4, AUTH_RESPONSE = 5, AUTH_OK = 6,
            REQUEST = 7, RESULT_HEADER = 8, ROW_BATCH = 9, DONE = 10, ERROR = 11, CANCEL = 12, CREDIT = 13,
            PING = 14, PONG = 15, GOAWAY = 16;
    /** Optional kind 128: the tenant's layout, the answer to a layout request (SE2496). */
    static final int LAYOUT = 128;
    static final int FLAG_COMPRESSED = 1, FLAG_LAST = 2;
    static final String VERSION = "0.1.0";
    private static final byte[] PREFACE = "SPRIG\u0000\u0001\u0000".getBytes(StandardCharsets.ISO_8859_1);

    /** A frame. */
    record Frame(int kind, int flags, int channel, int request, byte[] body) {
        boolean last() {
            return (flags & FLAG_LAST) != 0;
        }
    }

    /** The end of a request's frames: the connection or the channel went away. */
    static final Frame GONE = new Frame(-1, FLAG_LAST, 0, 0, new byte[0]);

    private final Socket socket;
    private final InputStream in;
    private final OutputStream out;
    /** The read buffer: bytes [rpos, rlen) are read from the socket and not yet parsed. Reader thread only. */
    private final byte[] rbuf = new byte[64 * 1024];
    private int rpos, rlen;
    /** Threads to wake once the bytes read so far are parsed (the reader thread's list). */
    private final List<Thread> wake = new ArrayList<>();
    /** The write buffer: frames waiting for the thread that writes. Guarded by wlock. */
    private final Object wlock = new Object();
    private byte[] wbuf = new byte[64 * 1024];
    private byte[] wspare = new byte[64 * 1024];
    private int wlen;
    private boolean writing;
    private IOException wfail;
    private final Map<Long, Pending> routes = new ConcurrentHashMap<>();
    private final Map<Integer, ServerError> ended = new ConcurrentHashMap<>();
    private final AtomicInteger nextId = new AtomicInteger(10);
    private final boolean[] channels;
    /** Bytes of a result the server sends before the first Credit (Welcome's initial_window_bytes). */
    final int window;
    private volatile SQLException closed;
    final long connectionId;
    final String tenant;
    /** The address this connection reached, host:port. */
    final String addr;

    /** How to connect; {@code attributes} go in Hello beside the application (the smart driver's). */
    public record Options(String host, int port, String user, String password, String token, boolean tls,
            String application, int timeoutMs, Map<String, String> attributes) {
        public Options(String host, int port, String user, String password, String token, boolean tls,
                String application, int timeoutMs) {
            this(host, port, user, password, token, tls, application, timeoutMs, Map.of());
        }

        /** The same options for another address and attributes. */
        Options at(String hostPort, Map<String, String> attrs) {
            HostPort hp = HostPort.parse(hostPort);
            return new Options(hp.host(), hp.port(), user, password, token, tls, application, timeoutMs, attrs);
        }
    }

    /** A host:port, IPv6 in brackets; the port 54726 when missing. */
    record HostPort(String host, int port) {
        static HostPort parse(String a) {
            a = a.trim();
            int colon = a.lastIndexOf(':');
            int close = a.lastIndexOf(']');
            if (colon > close && colon > 0 && (a.startsWith("[") || a.indexOf(':') == colon)) {
                String h = a.substring(0, colon);
                return new HostPort(h.startsWith("[") ? h.substring(1, h.length() - 1) : h,
                        Integer.parseInt(a.substring(colon + 1)));
            }
            return new HostPort(a.startsWith("[") ? a.substring(1, a.length() - 1) : a, 54726);
        }

        @Override
        public String toString() {
            return (host.indexOf(':') >= 0 ? "[" + host + "]" : host) + ":" + port;
        }
    }

    /** Thrown when a request failed before it was sent (its connection had closed): it certainly didn't run. */
    static final class NotSent extends SQLNonTransientConnectionException {
        private static final long serialVersionUID = 1L;

        NotSent(SQLException cause) {
            super(cause.getMessage(), cause.getSQLState(), cause.getErrorCode(), cause);
        }
    }

    public NativeConnection(Options o) throws SQLException {
        try {
            Socket s = new Socket();
            s.connect(new InetSocketAddress(o.host(), o.port()), o.timeoutMs());
            s.setTcpNoDelay(true);
            s.setSoTimeout(o.timeoutMs());
            if (o.tls()) {
                SSLSocket t = (SSLSocket) ((SSLSocketFactory) SSLSocketFactory.getDefault())
                        .createSocket(s, o.host(), o.port(), true);
                SSLParameters p = t.getSSLParameters();
                p.setApplicationProtocols(new String[] {"sprig/1"});
                p.setEndpointIdentificationAlgorithm("HTTPS");
                t.setSSLParameters(p);
                t.startHandshake();
                s = t;
            }
            socket = s;
            in = s.getInputStream();
            out = s.getOutputStream();
            synchronized (wlock) {
                append(PREFACE, 0, PREFACE.length);
            }
            Proto.Writer h = new Proto.Writer().uint(1, 1).uint(2, 1).str(4, "sprig-driver-java").str(5, VERSION);
            if (o.application() != null) {
                h.message(6, new Proto.Writer().str(1, "application").str(2, o.application()).toBytes());
            }
            if (o.attributes() != null) {
                for (Map.Entry<String, String> a : o.attributes().entrySet()) {
                    h.message(6, new Proto.Writer().str(1, a.getKey()).str(2, a.getValue()).toBytes());
                }
            }
            write(new Frame(HELLO, 0, 0, 1, h.toBytes()));
            Frame w = expect(WELCOME);
            int maxChannels = 64;
            long id = 0;
            long win = 0;
            for (Proto.Field f : Proto.fields(w.body())) {
                if (f.num == 1 && f.u != 1) {
                    throw new SQLNonTransientConnectionException("the server chose protocol version " + f.u, "08001");
                }
                if (f.num == 5) {
                    id = f.u;
                }
                if (f.num == 7) {
                    maxChannels = (int) f.u;
                }
                if (f.num == 9) {
                    win = f.u;
                }
            }
            connectionId = id;
            window = win > 0 && win <= Integer.MAX_VALUE ? (int) win : 1 << 20;
            channels = new boolean[maxChannels + 1];
            channels[0] = true;
            Frame ok;
            if (o.token() != null) {
                write(new Frame(AUTH_START, 0, 0, 2, new Proto.Writer().str(1, "BEARER").str(2, o.user())
                        .bytes(3, o.token().getBytes(StandardCharsets.UTF_8)).toBytes()));
                ok = expect(AUTH_OK);
            } else {
                Scram sc = new Scram(o.user(), o.password() == null ? "" : o.password());
                write(new Frame(AUTH_START, 0, 0, 2,
                        new Proto.Writer().str(1, "SCRAM-SHA-256").str(2, o.user()).bytes(3, sc.first()).toBytes()));
                byte[] first = payload(expect(AUTH_CHALLENGE).body());
                write(new Frame(AUTH_RESPONSE, 0, 0, 2, new Proto.Writer().bytes(1, sc.fin(first)).toBytes()));
                ok = expect(AUTH_OK);
                if (!sc.verify(payload(ok.body()))) {
                    throw new SQLNonTransientConnectionException("the server didn't prove it knows the password", "08004");
                }
            }
            String t = "";
            for (Proto.Field f : Proto.fields(ok.body())) {
                if (f.num == 2) {
                    t = f.str();
                }
            }
            tenant = t;
            addr = new HostPort(o.host(), o.port()).toString();
            s.setSoTimeout(0);
        } catch (IOException | GeneralSecurityException e) {
            throw new SQLNonTransientConnectionException("sprig: can't connect: " + e.getMessage(), "08001", e);
        }
        Thread r = new Thread(this::readLoop, "sprigdb-reader-" + connectionId);
        r.setDaemon(true);
        r.start();
    }

    private static byte[] payload(byte[] body) {
        for (Proto.Field f : Proto.fields(body)) {
            if (f.num == 1) {
                return f.bytes;
            }
        }
        return new byte[0];
    }

    /**
     * Reads more bytes from the socket into the read buffer (keeping the unparsed ones). Before it may block, it wakes
     * the threads whose answers the parsed bytes completed.
     */
    private void fill() throws IOException {
        wakeAll();
        if (rpos > 0) {
            System.arraycopy(rbuf, rpos, rbuf, 0, rlen - rpos);
            rlen -= rpos;
            rpos = 0;
        }
        int n = in.read(rbuf, rlen, rbuf.length - rlen);
        if (n < 0) {
            throw new EOFException("the server closed the connection");
        }
        rlen += n;
    }

    private void wakeAll() {
        for (int i = 0; i < wake.size(); i++) {
            LockSupport.unpark(wake.get(i));
        }
        wake.clear();
    }

    private static int le32(byte[] b, int i) {
        return (b[i] & 0xFF) | (b[i + 1] & 0xFF) << 8 | (b[i + 2] & 0xFF) << 16 | (b[i + 3] & 0xFF) << 24;
    }

    private Frame read() throws IOException {
        while (rlen - rpos < 12) {
            fill();
        }
        int len = le32(rbuf, rpos);
        int kind = rbuf[rpos + 4] & 0xFF, flags = rbuf[rpos + 5] & 0xFF;
        int channel = (rbuf[rpos + 6] & 0xFF) | (rbuf[rpos + 7] & 0xFF) << 8, request = le32(rbuf, rpos + 8);
        if (len < 0 || len > (256 << 20)) {
            throw new IOException("a frame over 256 MiB");
        }
        rpos += 12;
        byte[] body = new byte[len];
        int got = Math.min(len, rlen - rpos);
        System.arraycopy(rbuf, rpos, body, 0, got);
        rpos += got;
        while (got < len) {
            // The rest of a large body: straight into it, after waking whoever is complete.
            wakeAll();
            int n = in.read(body, got, len - got);
            if (n < 0) {
                throw new EOFException("the server closed the connection");
            }
            got += n;
        }
        if ((flags & FLAG_COMPRESSED) != 0) {
            throw new IOException("a compressed frame, though none was offered");
        }
        return new Frame(kind, flags, channel, request, body);
    }

    private Frame expect(int kind) throws IOException, SQLException {
        Frame f = read();
        if (f.kind() == ERROR) {
            throw ServerError.decode(f.body());
        }
        if (f.kind() != kind) {
            throw new SQLNonTransientConnectionException("expected frame kind " + kind + ", got " + f.kind(), "08S01");
        }
        return f;
    }

    void write(Frame f) throws IOException {
        write(f.kind(), f.flags(), f.channel(), f.request(), f.body());
    }

    /**
     * Writes one frame. Frames written by several threads at once go out together: the thread that finds no write
     * running writes everything buffered, again until the buffer is empty, while the others only add their frames and
     * return (their frames go out in that thread's next write). A failed socket write fails every later write and
     * closes the connection, so a request whose frame was buffered then ends with the connection's error.
     */
    void write(int kind, int flags, int channel, int request, byte[] body) throws IOException {
        synchronized (wlock) {
            if (wfail != null) {
                throw wfail;
            }
            ensure(12 + body.length);
            byte[] b = wbuf;
            int i = wlen;
            int n = body.length;
            b[i] = (byte) n;
            b[i + 1] = (byte) (n >>> 8);
            b[i + 2] = (byte) (n >>> 16);
            b[i + 3] = (byte) (n >>> 24);
            b[i + 4] = (byte) kind;
            b[i + 5] = (byte) flags;
            b[i + 6] = (byte) channel;
            b[i + 7] = (byte) (channel >>> 8);
            b[i + 8] = (byte) request;
            b[i + 9] = (byte) (request >>> 8);
            b[i + 10] = (byte) (request >>> 16);
            b[i + 11] = (byte) (request >>> 24);
            System.arraycopy(body, 0, b, i + 12, n);
            wlen = i + 12 + n;
            if (writing) {
                return;
            }
            writing = true;
        }
        flushAll();
    }

    /** Appends raw bytes to the write buffer (wlock held). */
    private void append(byte[] v, int off, int n) {
        ensure(n);
        System.arraycopy(v, off, wbuf, wlen, n);
        wlen += n;
    }

    private void ensure(int n) {
        if (wlen + n > wbuf.length) {
            byte[] b = new byte[Math.max(wbuf.length * 2, wlen + n)];
            System.arraycopy(wbuf, 0, b, 0, wlen);
            wbuf = b;
        }
    }

    /** Writes the buffer until it is empty; the caller set {@code writing}. */
    private void flushAll() throws IOException {
        while (true) {
            byte[] b;
            int n;
            synchronized (wlock) {
                if (wlen == 0) {
                    writing = false;
                    return;
                }
                b = wbuf;
                n = wlen;
                wbuf = wspare;
                wlen = 0;
            }
            try {
                out.write(b, 0, n);
            } catch (IOException e) {
                synchronized (wlock) {
                    wfail = e;
                    writing = false;
                    wlen = 0;
                }
                shut(null);
                throw e;
            }
            synchronized (wlock) {
                // Keep a grown buffer only while it is moderate.
                wspare = b.length > (1 << 20) ? new byte[64 * 1024] : b;
            }
        }
    }

    private static long key(int channel, int request) {
        return ((long) channel << 32) | (request & 0xFFFFFFFFL);
    }

    private void readLoop() {
        try {
            while (true) {
                Frame f = read();
                if (f.kind() == GOAWAY) {
                    ServerError reason = null;
                    for (Proto.Field x : Proto.fields(f.body())) {
                        if (x.num == 1) {
                            reason = ServerError.decode(x.bytes);
                        }
                    }
                    shut(reason);
                    return;
                }
                if (f.kind() == PING) {
                    wakeAll();
                    write(new Frame(PONG, 0, f.channel(), f.request(), f.body()));
                    continue;
                }
                if (f.kind() == ERROR && f.request() == 0 && f.channel() != 0) {
                    ended.put(f.channel(), ServerError.decode(f.body()));
                    routes.forEach((k, q) -> {
                        if ((k >>> 32) == f.channel()) {
                            routes.remove(k);
                            Pending.wakeNow(q.offer(GONE));
                        }
                    });
                    continue;
                }
                long k = key(f.channel(), f.request());
                Pending q = f.last() ? routes.remove(k) : routes.get(k);
                if (q != null) {
                    Thread t = q.offer(f);
                    if (t != null) {
                        wake.add(t);
                    }
                }
            }
        } catch (IOException e) {
            shut(null);
        } finally {
            // Whoever's answer is complete wakes, whatever ended the loop.
            wakeAll();
        }
    }

    private void shut(ServerError reason) {
        if (closed == null) {
            closed = reason != null
                    ? new SQLNonTransientConnectionException("the connection is closed: " + reason.getMessage(), "08S01", reason)
                    : new SQLNonTransientConnectionException("the connection is closed", "08S01");
        }
        routes.forEach((k, q) -> {
            routes.remove(k);
            Pending.wakeNow(q.offer(GONE));
        });
        try {
            socket.close();
        } catch (IOException ignored) {
            // closing
        }
    }

    /** The error for a request whose frames stopped on channel ch. */
    SQLException gone(int channel) {
        ServerError e = ended.get(channel);
        if (e != null) {
            return e;
        }
        return closed != null ? closed : new SQLNonTransientConnectionException("the connection is closed", "08S01");
    }

    /**
     * A pending request: its id and the frames that arrived for it, handed from the reader thread to the one thread that
     * takes them (no queue object or lock per frame; the reader wakes the taker only when it waits).
     */
    static final class Pending {
        private final int id;
        private Frame first;
        private ArrayDeque<Frame> rest;
        private Thread waiter;

        Pending(int id) {
            this.id = id;
        }

        int id() {
            return id;
        }

        /** Adds f; the thread to wake (it waits for it), or null. */
        synchronized Thread offer(Frame f) {
            if (first == null) {
                first = f;
            } else {
                if (rest == null) {
                    rest = new ArrayDeque<>(4);
                }
                rest.add(f);
            }
            Thread t = waiter;
            waiter = null;
            return t;
        }

        /** Wakes t now (outside the reader's batch: a closing connection or channel). */
        static void wakeNow(Thread t) {
            if (t != null) {
                LockSupport.unpark(t);
            }
        }

        private synchronized Frame poll(boolean wait) {
            Frame f = first;
            if (f != null) {
                first = rest == null ? null : rest.poll();
                waiter = null;
            } else if (wait) {
                waiter = Thread.currentThread();
            }
            return f;
        }

        /** The next frame, waiting for it. */
        Frame take() throws InterruptedException {
            while (true) {
                Frame f = poll(true);
                if (f != null) {
                    return f;
                }
                LockSupport.park(this);
                if (Thread.interrupted()) {
                    synchronized (this) {
                        waiter = null;
                    }
                    throw new InterruptedException();
                }
            }
        }
    }

    Pending send(int channel, int kind, byte[] body) throws SQLException {
        if (closed != null) {
            throw new NotSent(closed);
        }
        ServerError e = ended.get(channel);
        if (e != null) {
            throw e;
        }
        int id = nextId.incrementAndGet();
        Pending q = new Pending(id);
        routes.put(key(channel, id), q);
        try {
            write(kind, 0, channel, id, body);
        } catch (IOException x) {
            shut(null);
            throw gone(channel);
        }
        return q;
    }

    /** Whether the server ended channel ch's session. */
    boolean channelEnded(int ch) {
        return ended.containsKey(ch);
    }

    /** Channels open on the connection. */
    synchronized int openSessions() {
        int n = 0;
        for (int i = 1; i < channels.length; i++) {
            if (channels[i]) {
                n++;
            }
        }
        return n;
    }

    synchronized int maxChannels() {
        return channels.length - 1;
    }

    /** Requests sent so far (wraps): how busy the server's one reader of this socket is. */
    int requestsSent() {
        return nextId.get();
    }

    /** Where the tenant's data is served (SE2496); null from a server that doesn't answer layout requests. */
    public Layout layout() throws SQLException {
        Pending p = send(0, REQUEST, new Proto.Writer().message(4, new byte[0]).toBytes());
        Frame f = take(p, 0);
        if (f.kind() == LAYOUT) {
            return Layout.decode(f.body());
        }
        if (f.kind() == ERROR) {
            return null; // an older server: a request it can't read
        }
        throw new SQLException("a layout request answered frame kind " + f.kind(), "08S01");
    }

    synchronized int takeChannel() throws SQLException {
        for (int i = 1; i < channels.length; i++) {
            if (!channels[i]) {
                channels[i] = true;
                return i;
            }
        }
        throw new SQLException("every channel of the connection is open", "08004");
    }

    synchronized void freeChannel(int ch) {
        channels[ch] = false;
        ended.remove(ch);
    }

    public boolean isClosed() {
        return closed != null;
    }

    /** Opens a session, in database when not null. */
    public NativeSession session(String database) throws SQLException {
        return session(database, null);
    }

    /** Opens a session; taken (when not null) runs once the channel number is taken, or the open failed before. */
    NativeSession session(String database, Runnable taken) throws SQLException {
        int ch;
        try {
            ch = takeChannel();
        } finally {
            if (taken != null) {
                taken.run();
            }
        }
        try {
            Proto.Writer o = new Proto.Writer().uint(1, ch).str(2, database);
            Pending p = send(0, REQUEST, new Proto.Writer().message(1, o.toBytes()).toBytes());
            Frame f = take(p, 0);
            if (f.kind() == ERROR) {
                throw ServerError.decode(f.body());
            }
            return new NativeSession(this, ch);
        } catch (SQLException e) {
            freeChannel(ch);
            throw e;
        }
    }

    Frame take(Pending p, int channel) throws SQLException {
        try {
            Frame f = p.take();
            if (f == GONE) {
                throw gone(channel);
            }
            return f;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SQLException("interrupted", "70100", e);
        }
    }

    @Override
    public void close() {
        if (closed == null) {
            try {
                write(new Frame(GOAWAY, FLAG_LAST, 0, 0, new byte[0]));
            } catch (IOException ignored) {
                // closing anyway
            }
        }
        shut(null);
    }
}

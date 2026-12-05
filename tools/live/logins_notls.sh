#!/usr/bin/env bash
# MySQL and MariaDB logins without TLS, with the clients people use, against
# a running stack (tools/live/run.sh logins-notls starts one): MySQL 8.4's and
# 8.0's `mysql`, MariaDB 11.8's `mariadb`, sysbench (libmysqlclient), MySQL
# Connector/J and MariaDB Connector/J. Each case's expected answer is what
# MySQL 8.4.11 and MariaDB 11.8.9 answered in the same case (black-box runs
# against those servers' containers):
#
#   - caching_sha2_password: a cold account's first login without TLS needs
#     the RSA key: a client that doesn't ask for it refuses by itself (2061),
#     one that asks (--get-server-public-key, MariaDB's clients,
#     allowPublicKeyRetrieval=true) logs in; then the scramble alone (the fast
#     cache) works for every client, until FLUSH PRIVILEGES, a password change
#     or a restart; a wrong password never fills it;
#   - the key is in SHOW STATUS (Caching_sha2_password_rsa_public_key) for
#     --server-public-key-path, and survives a restart (kept 0600);
#   - mysql_native_password: 1524 unless the tenant's auth.mysql_native_password
#     is on, then plaintext logins; sha256_password: the RSA exchange at every
#     login; plugins SprigDB doesn't have (ed25519, parsec, ...): 1524.
#
# Needs Docker (mysql:8.4.11, mariadb:11.8.9 and eclipse-temurin:21-jdk images),
# sysbench, curl, and the stack's tools/live/stack.sh. Prints PASS/FAIL per case;
# exits 1 if any failed.
#
#   tools/live/logins_notls.sh <tenant> <tenant password>
#
# Variables: NOTLS_JARS (a directory for the two driver jars; fetched from
# Maven Central when missing), NOTLS_GATEWAYS (the stack's gateway count; the
# key-kept-across-a-restart check needs 1).
set -uo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
STACK=$ROOT/tools/live/stack.sh
T=${1:?tenant}
TPW=${2:?tenant password}
P=$("$STACK" port 1 mysql)
M=$("$STACK" port 1 mariadb)
S=${SPRIG_LIVE_STATE:-$ROOT/target/live-stack}
N=${NOTLS_GATEWAYS:-1}
M84=mysql:8.4.11
MDB=mariadb:11.8.9
JDK=eclipse-temurin:21-jdk
CJ_VERSION=9.7.0
MJ_VERSION=3.5.11
JARS=${NOTLS_JARS:-$S/notls-jars}
W=$(mktemp -d)
chmod 755 "$W"
trap 'rm -rf "$W"' EXIT
R=$RANDOM
PW1='Notls-Pw1-x9!'
PW2='Notls-Pw2-y8!'
BAD='Notls-Wrong-0!'
FAILS=0
PASSES=0

say() { echo "notls: $*"; }
# check <name> <expected: ok | an error text> <output>
check() {
    local name=$1 want=$2 out
    out=$(echo "$3" | tr '\n' ' ' | sed -e 's/mysql: \[Warning\][^.]*\.//g' -e 's/  */ /g')
    local good=0
    if [[ $want == ok ]]; then
        [[ $out != *ERROR* && $out != *FATAL* && $out != *Exception* && $out == *OK:* ]] && good=1
    else
        [[ $out == *"$want"* ]] && good=1
    fi
    if ((good)); then
        PASSES=$((PASSES + 1))
        echo "PASS $name"
    else
        FAILS=$((FAILS + 1))
        echo "FAIL $name: wanted [$want], got [${out:0:400}]"
    fi
}
u() { echo "$T.$1$R"; }
# The clients. Each prints OK:<CURRENT_USER()> or its error.
my84() {
    local p=$1 user=$2 pw=$3
    shift 3
    docker run --rm --network host -v "$W:$W:ro" --entrypoint mysql $M84 -h127.0.0.1 -P"$p" -u"$user" -p"$pw" \
        --batch --skip-column-names "$@" -e "SELECT CONCAT('OK:', CURRENT_USER())" 2>&1
}
my80() {
    local p=$1 user=$2 pw=$3
    shift 3
    mysql -h127.0.0.1 -P"$p" -u"$user" -p"$pw" --batch --skip-column-names "$@" \
        -e "SELECT CONCAT('OK:', CURRENT_USER())" 2>&1
}
mdb() {
    local p=$1 user=$2 pw=$3
    shift 3
    docker run --rm --network host --entrypoint mariadb $MDB -h127.0.0.1 -P"$p" -u"$user" -p"$pw" \
        --batch --skip-column-names "$@" -e "SELECT CONCAT('OK:', CURRENT_USER())" 2>&1
}
cat >"$W/one.lua" <<'L'
function thread_init() drv = sysbench.sql.driver(); con = drv:connect() end
function event() con:query("SELECT 1") end
function thread_done() print("OK:sysbench") end
L
sb() {
    sysbench "$W/one.lua" --db-driver=mysql --mysql-host=127.0.0.1 --mysql-port="$1" --mysql-user="$2" \
        --mysql-password="$3" --mysql-db=notls --mysql-ssl=off --events=1 --threads=1 run 2>&1 |
        grep -E "FATAL|error|OK:" | head -3
}
cat >"$W/Login.java" <<'J'
import java.sql.*;
public class Login {
    public static void main(String[] a) {
        try (Connection c = DriverManager.getConnection(a[0], a[1], a[2]);
             Statement s = c.createStatement();
             ResultSet r = s.executeQuery("SELECT CURRENT_USER()")) {
            r.next();
            System.out.println("OK:" + r.getString(1));
        } catch (SQLException e) {
            System.out.println("ERROR " + e.getErrorCode() + " " + e.getSQLState() + ": " + e.getMessage());
        }
    }
}
J
# cj <url> <user> <pw>: MySQL Connector/J; mj: MariaDB Connector/J
cj() { docker run --rm --network host -v "$W:$W:ro" -v "$JARS:$JARS:ro" $JDK java -cp "$JARS/mysql-connector-j-$CJ_VERSION.jar" "$W/Login.java" "$@" 2>&1 | tail -2; }
mj() { docker run --rm --network host -v "$W:$W:ro" -v "$JARS:$JARS:ro" $JDK java -cp "$JARS/mariadb-java-client-$MJ_VERSION.jar" "$W/Login.java" "$@" 2>&1 | tail -2; }
jar() { # jar <group path> <artifact> <version>: from Maven Central, checked against its .sha1
    local f=$JARS/$2-$3.jar url=https://repo1.maven.org/maven2/$1/$2/$3/$2-$3.jar
    [[ -s $f ]] && return 0
    mkdir -p "$JARS"
    curl -fsS -o "$f.part" "$url" && curl -fsS -o "$f.sha1" "$url.sha1" &&
        [[ $(sha1sum "$f.part" | cut -d' ' -f1) == $(cut -c1-40 "$f.sha1") ]] && mv "$f.part" "$f" ||
        { rm -f "$f.part"; say "couldn't fetch $2 $3"; return 1; }
}
# adm <port> <sql>: as the tenant's app login (it fetches the key; TLS when offered)
adm() {
    mysql -h127.0.0.1 -P"$1" -u"$T.app" -p"$TPW" --get-server-public-key --batch --skip-column-names -e "$2" 2>&1 |
        grep -v "Using a password"
}
admm() {
    docker run --rm --network host --entrypoint mariadb $MDB -h127.0.0.1 -P"$1" -u"$T.app" -p"$TPW" --skip-ssl \
        --batch --skip-column-names -e "$2" 2>&1
}
setdc() { "$STACK" setdc "$1" "$2" >/dev/null; }
settle() { # settle <seconds>: settings reach the gateways
    sleep "${1:-3}"
}

jar com/mysql mysql-connector-j $CJ_VERSION || exit 1
jar org/mariadb/jdbc mariadb-java-client $MJ_VERSION || exit 1

say "tenant $T, mysql $P, mariadb $M, $N gateway(s), run $R"
# Listeners without TLS: a client can't fall back to TLS by itself
# (libmysqlclient's default is PREFERRED, sysbench's --mysql-ssl=off keeps it).
setdc listener.mysql.tls '"off"'
setdc listener.mariadb.tls '"off"'
# MySQL 8.4's default: mysql_native_password not loaded.
"$STACK" ctl settings set auth.mysql_native_password false --scope "tenant:$T" --reason notls --yes >/dev/null
settle 5
adm "$P" "CREATE DATABASE IF NOT EXISTS notls" >/dev/null
for n in c1 c2 c3 c4 c5 c6; do
    adm "$P" "CREATE USER '$n$R'@'%' IDENTIFIED BY '$PW1'; GRANT SELECT ON notls.* TO '$n$R'@'%'" >/dev/null
done

say "-- caching_sha2_password on the MySQL port"
check A01-my84-cold-no-key "ERROR 2061" "$(my84 "$P" "$(u c1)" "$PW1" --ssl-mode=DISABLED)"
check A02-my80-cold-no-key "ERROR 2061" "$(my80 "$P" "$(u c1)" "$PW1" --ssl-mode=DISABLED)"
check A03-sysbench-cold "error 2061" "$(sb "$P" "$(u c1)" "$PW1")"
check A04-cold-wrong-pw-no-key "ERROR 2061" "$(my84 "$P" "$(u c1)" "$BAD" --ssl-mode=DISABLED)"
check A05-cold-wrong-pw-key "ERROR 1045" "$(my84 "$P" "$(u c1)" "$BAD" --ssl-mode=DISABLED --get-server-public-key)"
check A06-wrong-pw-filled-nothing "ERROR 2061" "$(my84 "$P" "$(u c1)" "$PW1" --ssl-mode=DISABLED)"
check A07-my84-get-key ok "$(my84 "$P" "$(u c1)" "$PW1" --ssl-mode=DISABLED --get-server-public-key)"
check A08-my84-fast ok "$(my84 "$P" "$(u c1)" "$PW1" --ssl-mode=DISABLED)"
check A09-my80-fast ok "$(my80 "$P" "$(u c1)" "$PW1" --ssl-mode=DISABLED)"
check A10-sysbench-fast ok "$(sb "$P" "$(u c1)" "$PW1")"
check A11-fast-wrong-pw "ERROR 2061" "$(my84 "$P" "$(u c1)" "$BAD" --ssl-mode=DISABLED)"
check A12-mariadb-cli-cold ok "$(mdb "$P" "$(u c2)" "$PW1" --skip-ssl)"
check A13-after-mariadb-cli-fast ok "$(my84 "$P" "$(u c2)" "$PW1" --ssl-mode=DISABLED)"
check A14-flush ok "OK: $(adm "$P" "FLUSH PRIVILEGES")"
check A15-after-flush "ERROR 2061" "$(my84 "$P" "$(u c1)" "$PW1" --ssl-mode=DISABLED)"
check A16-refill ok "$(my84 "$P" "$(u c1)" "$PW1" --ssl-mode=DISABLED --get-server-public-key)"
adm "$P" "ALTER USER '$(echo c1$R)'@'%' IDENTIFIED BY '$PW2'" >/dev/null
check A17-new-pw-cold "ERROR 2061" "$(my84 "$P" "$(u c1)" "$PW2" --ssl-mode=DISABLED)"
check A18-old-pw-refused "ERROR 1045" "$(my84 "$P" "$(u c1)" "$PW1" --ssl-mode=DISABLED --get-server-public-key)"
check A19-new-pw-key ok "$(my84 "$P" "$(u c1)" "$PW2" --ssl-mode=DISABLED --get-server-public-key)"
adm "$P" "SHOW STATUS LIKE 'Caching_sha2_password_rsa_public_key'" | sed -e 's/^[^\t]*\t//' -e 's/\\n/\n/g' >"$W/pub.pem"
check A20-status-key "lines 1" "lines $(grep -c -- '-----BEGIN PUBLIC KEY-----' "$W/pub.pem")"
check A21-rsa-public-key-same "same" "$(adm "$P" "SHOW STATUS LIKE 'Rsa_public_key'" | sed -e 's/^[^\t]*\t//' -e 's/\\n/\n/g' |
    cmp -s - "$W/pub.pem" && echo same)"
check A22-pinned-key-cold ok "$(my84 "$P" "$(u c3)" "$PW1" --ssl-mode=DISABLED --server-public-key-path="$W/pub.pem")"
openssl genrsa -out "$W/other.key" 2048 >/dev/null 2>&1 && openssl rsa -in "$W/other.key" -pubout -out "$W/other.pem" >/dev/null 2>&1
check A23-another-key-refused "ERROR 1045" "$(my84 "$P" "$(u c4)" "$PW1" --ssl-mode=DISABLED --server-public-key-path="$W/other.pem")"
URL="jdbc:mysql://127.0.0.1:$P/notls?sslMode=DISABLED"
check A24-cj-cold-no-retrieval "Public Key Retrieval is not allowed" "$(cj "$URL" "$(u c4)" "$PW1")"
check A25-cj-cold-retrieval ok "$(cj "$URL&allowPublicKeyRetrieval=true" "$(u c4)" "$PW1")"
check A26-cj-fast ok "$(cj "$URL" "$(u c4)" "$PW1")"
check A27-cj-wrong-pw "ERROR 1045" "$(cj "$URL&allowPublicKeyRetrieval=true" "$(u c4)" "$BAD")"
MURL="jdbc:mariadb://127.0.0.1:$M/notls"
check A28-mariadb-cj-cold-retrieval ok "$(mj "$MURL?allowPublicKeyRetrieval=true" "$(u c5)" "$PW1")"
check A29-mariadb-cj-fast ok "$(mj "$MURL" "$(u c5)" "$PW1")"

say "-- other plugins on the MySQL port"
check B01-native-not-loaded "ERROR 1524 (HY000) at line 1: Plugin 'mysql_native_password' is not loaded" \
    "$(adm "$P" "CREATE USER 'n1$R'@'%' IDENTIFIED WITH mysql_native_password BY '$PW1'")"
check B02-native-alter-not-loaded "Plugin 'mysql_native_password' is not loaded" \
    "$(adm "$P" "ALTER USER 'c6$R'@'%' IDENTIFIED WITH mysql_native_password BY '$PW1'")"
check B03-unknown-plugin "ERROR 1524 (HY000) at line 1: Plugin 'foo_plugin' is not loaded" \
    "$(adm "$P" "CREATE USER 'f1$R'@'%' IDENTIFIED WITH foo_plugin BY '$PW1'")"
check B04-clear-password-plugin "Plugin 'mysql_clear_password' is not loaded" \
    "$(adm "$P" "CREATE USER 'f2$R'@'%' IDENTIFIED WITH mysql_clear_password BY '$PW1'")"
"$STACK" ctl settings set auth.mysql_native_password true --scope "tenant:$T" --reason notls --yes >/dev/null
settle 5
adm "$P" "CREATE USER 'n1$R'@'%' IDENTIFIED WITH mysql_native_password BY '$PW1'; GRANT SELECT ON notls.* TO 'n1$R'@'%'" >/dev/null
check B05-native-show-create "IDENTIFIED WITH 'mysql_native_password'" "$(adm "$P" "SHOW CREATE USER 'n1$R'@'%'")"
check B06-native-my84 ok "$(my84 "$P" "$(u n1)" "$PW1" --ssl-mode=DISABLED)"
check B07-native-my80 ok "$(my80 "$P" "$(u n1)" "$PW1" --ssl-mode=DISABLED)"
check B08-native-sysbench ok "$(sb "$P" "$(u n1)" "$PW1")"
check B09-native-mariadb-cli ok "$(mdb "$P" "$(u n1)" "$PW1" --skip-ssl)"
check B10-native-cj ok "$(cj "$URL" "$(u n1)" "$PW1")"
check B11-native-wrong-pw "ERROR 1045" "$(my84 "$P" "$(u n1)" "$BAD" --ssl-mode=DISABLED)"
adm "$P" "ALTER USER 'n1$R'@'%' IDENTIFIED BY '$PW2'" >/dev/null
check B12-alter-keeps-plugin "IDENTIFIED WITH 'mysql_native_password'" "$(adm "$P" "SHOW CREATE USER 'n1$R'@'%'")"
adm "$P" "CREATE USER 's1$R'@'%' IDENTIFIED WITH sha256_password BY '$PW1'; GRANT SELECT ON notls.* TO 's1$R'@'%'" >/dev/null
check B13-sha256-show-create "IDENTIFIED WITH 'sha256_password'" "$(adm "$P" "SHOW CREATE USER 's1$R'@'%'")"
check B14-sha256-my84 ok "$(my84 "$P" "$(u s1)" "$PW1" --ssl-mode=DISABLED)"
check B15-sha256-my80 ok "$(my80 "$P" "$(u s1)" "$PW1" --ssl-mode=DISABLED)"
check B16-sha256-mariadb-cli ok "$(mdb "$P" "$(u s1)" "$PW1" --skip-ssl)"
check B17-sha256-sysbench ok "$(sb "$P" "$(u s1)" "$PW1")"
check B18-sha256-pinned ok "$(my84 "$P" "$(u s1)" "$PW1" --ssl-mode=DISABLED --server-public-key-path="$W/pub.pem")"
check B19-sha256-wrong-pw "ERROR 1045" "$(my84 "$P" "$(u s1)" "$BAD" --ssl-mode=DISABLED)"
check B20-sha256-cj ok "$(cj "$URL&allowPublicKeyRetrieval=true" "$(u s1)" "$PW1")"
adm "$P" "ALTER USER 's1$R'@'%' IDENTIFIED WITH caching_sha2_password BY '$PW1'" >/dev/null
check B21-back-to-sha2 "IDENTIFIED WITH 'caching_sha2_password'" "$(adm "$P" "SHOW CREATE USER 's1$R'@'%'")"

say "-- the MariaDB port"
check C01-ed25519 "ERROR 1524 (HY000) at line 1: Plugin 'ed25519' is not loaded" \
    "$(admm "$M" "CREATE USER 'e1$R'@'%' IDENTIFIED VIA ed25519 USING PASSWORD('$PW1')")"
check C02-parsec "Plugin 'parsec' is not loaded" \
    "$(admm "$M" "CREATE USER 'e2$R'@'%' IDENTIFIED VIA parsec USING PASSWORD('$PW1')")"
check C03-sha256-on-mariadb "Plugin 'sha256_password' is not loaded" \
    "$(admm "$M" "CREATE USER 'e3$R'@'%' IDENTIFIED VIA sha256_password USING PASSWORD('$PW1')")"
admm "$M" "CREATE USER 'm1$R'@'%' IDENTIFIED VIA mysql_native_password USING PASSWORD('$PW1'); GRANT SELECT ON notls.* TO 'm1$R'@'%'" >/dev/null
check C04-native-via-mariadb-cli ok "$(mdb "$M" "$(u m1)" "$PW1" --skip-ssl)"
check C05-native-via-my84 ok "$(my84 "$M" "$(u m1)" "$PW1" --ssl-mode=DISABLED)"
check C06-native-via-sysbench ok "$(sb "$M" "$(u m1)" "$PW1")"
check C07-native-wrong-pw "ERROR 1045" "$(mdb "$M" "$(u m1)" "$BAD" --skip-ssl)"
check C08-sha2-mariadb-cli ok "$(mdb "$M" "$(u c6)" "$PW1" --skip-ssl)"

say "-- a TLS login fills the cache too"
setdc listener.mysql.tls '"optional"'
settle 5
adm "$P" "FLUSH PRIVILEGES" >/dev/null
check D01-cold-again "ERROR 2061" "$(my84 "$P" "$(u c3)" "$PW1" --ssl-mode=DISABLED)"
check D02-tls-login ok "$(my84 "$P" "$(u c3)" "$PW1" --ssl-mode=REQUIRED)"
check D03-after-tls-fast ok "$(my84 "$P" "$(u c3)" "$PW1" --ssl-mode=DISABLED)"
setdc listener.mysql.tls '"off"'
settle 5

say "-- after a restart"
check E01-warm ok "$(my84 "$P" "$(u c3)" "$PW1" --ssl-mode=DISABLED)"
for i in $(seq 1 "$N"); do "$STACK" stop "gw$i" >/dev/null 2>&1; done
for i in $(seq 1 "$N"); do "$STACK" start "gw$i" >/dev/null 2>&1; done
for _ in $(seq 1 60); do adm "$P" "SELECT 1" 2>/dev/null | grep -qx 1 && break; sleep 2; done
check E02-cold-after-restart "ERROR 2061" "$(my84 "$P" "$(u c3)" "$PW1" --ssl-mode=DISABLED)"
# Modes only: the test never reads the key files.
check E03-private-key-0600 "mode 600" "mode $(stat -c %a "$S/engine-1/keys/private_key.pem" 2>&1)"
check E04-public-key-0644 "mode 644" "mode $(stat -c %a "$S/engine-1/keys/public_key.pem" 2>&1)"
check E05-key-dir-0700 "mode 700" "mode $(stat -c %a "$S/engine-1/keys" 2>&1)"
if [[ $N == 1 ]]; then
    check E06-key-kept "same" "$(adm "$P" "SHOW STATUS LIKE 'Caching_sha2_password_rsa_public_key'" |
        sed -e 's/^[^\t]*\t//' -e 's/\\n/\n/g' | cmp -s - "$W/pub.pem" && echo same)"
    check E07-pinned-after-restart ok "$(my84 "$P" "$(u c3)" "$PW1" --ssl-mode=DISABLED --server-public-key-path="$W/pub.pem")"
fi

# Back to the stack's defaults.
setdc listener.mysql.tls '"optional"'
setdc listener.mariadb.tls '"optional"'
"$STACK" ctl settings set auth.mysql_native_password true --scope "tenant:$T" --reason notls --yes >/dev/null
say "passed $PASSES, failed $FAILS"
((FAILS == 0))

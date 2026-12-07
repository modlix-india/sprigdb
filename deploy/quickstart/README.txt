SprigDB @VERSION@ for Linux (@ARCH@): one node, for trying it out
====================================================================

Not production-ready. SprigDB is in active development; expect changes
before 1.0.

Start it:

    ./bin/sprigdb-quickstart

It starts etcd, a controller, one SprigDB node and a worker on this machine,
creates the tenant "demo" with the user "demo.app", and prints the password
and how to connect with mysql, mariadb, mongosh, redis-cli and a Kafka client.
The client ports listen on 127.0.0.1 (3306, 3307, 27017, 6379, 9092, 5672,
7687, 8080); SPRIGDB_QS_PORTS changes them, and SPRIGDB_QS_BIND=0.0.0.0 opens
them to the network. SprigDB's native port (54726) stays off, as by
default. Data goes to ./sprigdb-data (SPRIGDB_QS_DATA). Ctrl-C
stops everything; starting again picks the data up. `./bin/sprigdb-quickstart
--help` lists every option.

Needs: Linux with glibc 2.36 or newer (Debian 12, Ubuntu 23.04 and later),
bash, and about 1.5 GB of free memory. Nothing else to install.

What is inside:

    bin/sprigdb             the SprigDB server (roles: gateway, controller, worker)
    bin/sprigctl            the admin tool
    bin/sprigdb-quickstart  the script that starts one node
    bin/etcd, bin/etcdctl   etcd, the control plane's store (Apache-2.0,
                            from @ETCD_IMAGE@; source at github.com/etcd-io/etcd)
    LICENSE, NOTICE         Apache License 2.0 and the third-party notices

SprigDB speaks the MySQL, MariaDB, MongoDB, Redis, Bolt, Kafka and AMQP
protocols and is compatible with their clients. It is not any of those
products and is not affiliated with their owners; the names are trademarks
of their respective owners.

Documentation: docs/ in the repository, starting at docs/get-started/quick-start.md.

What is hopsfs-mount
====================

Allows to mount remote HopsFS as a local Linux filesystem and allow arbitrary applications / shell scripts to access HopsFS as normal files and directories in efficient and secure way.

Usage 
-----

```
Usage of ./hopsfs-mount:
  ./hopsfs-mount [Options] Namenode:Port MountPoint

Options:
  -allowOther
        Allow other users to use the filesystem (default true)
  -allowedPrefixes string
        Comma-separated list of allowed path prefixes on the remote file system, if specified the mount point will expose access to those prefixes only. Every directory between -srcDir and a prefix must itself be allowed, or the prefix cannot be reached; allowing a directory exposes everything under it (default "*")
  -cacheAttrsTimeSecs int
        Cache INodes' Attrs. Set to 0 to disable caching INode attrs. (default 5)
  -cacheListingAttrsSecs int
        Seconds the attributes from a directory listing stay cached, counted from the end of the listing. Attributes from a stat keep cacheAttrsTimeSecs. The value of cacheAttrsTimeSecs gives the behaviour before this flag; 0 keeps none, so each entry's first stat after a listing goes to the namenode. Not given, it is 0 when cacheAttrsTimeSecs is 0. (default 60)
  -clientCertificate string
        Client certificate location (default "/srv/hops/super_crypto/hdfs/hdfs_certificate_bundle.pem")
  -clientKey string
        Client key location (default "/srv/hops/super_crypto/hdfs/hdfs_priv.pem")
  -delaySyncUntilClose
        Delay sync/flush operations until file close (default true)
  -enableDefaultPermissions
        Enable FUSE default_permissions option. If disabled, permissions are not checked by kernel and only checked on server side (default true)
  -enablePageCache
        Enable Linux Page Cache
  -evictNodesMemoryPercent int
        When the live Go heap is above this percentage of the Go memory limit, the kernel is asked to forget closed files, oldest first. Directories are never evicted (default 60)
  -fallBackGroup string
        Local group name if the DFS group is not found on the local file system (default "root")
  -fallBackUser string
        Local user name if the DFS user is not found on the local file system (default "root")
  -fuse.debug
        log FUSE processing details
  -getGroupFromHopsFSDatasetPath
        Get the group from hopsfs dataset path. This will work if a hopsworks project is mounted
  -hopsFSGroupName string
        HopsFS groupname
  -hopsFSUserName string
        HopsFS username
  -lazy
        Allows to mount HopsFS filesystem before HopsFS is available
  -namenodeDialTimeout duration
        Time limit for establishing a connection to the namenode, including the TLS handshake. Negative disables the limit (default 30s)
  -namenodeTcpUserTimeout duration
        TCP_USER_TIMEOUT for namenode connections: how long sent data may stay unacknowledged before the connection is declared dead. Catches a namenode whose address vanished without closing the connection. Negative disables it (default 30s)
  -logFile string
        Log file path. By default the log is written to console
  -logLevel string
        logs to be printed. error, warn, info, debug, trace (default "info")
  -maxPacketsInFlight int
        Packets of 64 KB a file being written sends to the datanode before it waits for an ack. A file is written at no more than this many packets for each round trip to the datanode, so a higher value is faster when the datanode is far away, and leaves less of a shared line to other traffic (default 20)
  -maxUnreferencedNodes int
        Most nodes kept for directory entries that were listed but not looked up yet. Each lives for cacheListingAttrsSecs and takes about 600 bytes. Entries listed beyond this get no node and cost one backend call when looked up (default 400000)
  -maxReadaheadBytes int
        Largest kernel readahead, in bytes, the mount accepts (1-8388608). The kernel uses the lower of this and the mount's read_ahead_kb, so a readahead above the kernel default must also be written to /sys/class/bdi/<major>:<minor>/read_ahead_kb before the mount is served (default 65536)
  -numConnections int
        Number of connections with the namenode (default 1)
  -numExtraConnections int
        Connections added on demand, on top of numConnections, while every connection is busy; a request under a subtree operation keeps its connection busy for as long as the operation runs. An added connection stays open until the mount exits. 0 disables (default 20)
  -readOnly
        Enables mount with readonly
  -refuseNodesMemoryPercent int
        When the live Go heap is above this percentage of the Go memory limit, lookups of entries the mount does not hold, listings, create and mkdir fail with ENOMEM, until the heap is back below evictNodesMemoryPercent. 100 turns this off (default 90)
  -retryMaxAttempts int
        Maxumum retry attempts for failed operations (default 10)
  -retryMaxDelay duration
        maximum delay between retries (default 1m0s)
  -retryMinDelay duration
        minimum delay between retries (note, first retry always happens immediatelly) (default 1s)
  -retryTimeLimit duration
        time limit for all retry attempts for failed operations (default 5m0s)
  -rootCABundle string
        Root CA bundle location  (default "/srv/hops/super_crypto/hdfs/hops_root_ca.pem")
  -srcDir string
        HopsFS src directory (default "/")
  -stageDir string
        stage directory for writing files (default "/tmp")
  -stagingCacheDiskCheckInterval duration
        Interval for checking disk usage for cache eviction (default 1s)
  -stagingCacheMaxDiskUsage float
        Max disk usage ratio for caching staging files (0.0-0.8, default: 0.60)
  -stagingCacheMaxDownloadSize int
        Max file size in bytes to download for caching (default: 1MB)
  -stagingCacheMaxEntries int
        Max staging files to cache locally (0 to disable) (default 10240)
  -stagingCacheMaxFileSize int
        Max file size in bytes to cache locally (default: 256MB)
  -stagingCacheStatsReportingInterval duration
        Interval for cache hit ratio reporting (0 to disable, e.g., 1m for every minute)
  -tls
        Enables tls connections
  -umask string
        Umask for the file system. Must be a 3 or 4 digit octal number.
  -version
        Print version
  -virtualDirectories string
        Virtual directory specs exposed at the mount root. Either a semicolon-separated
        compact form (<name>:<backend-root>:<backend-dirs>;...) or a JSON array of
        {name,paths,backendRoot} objects. See the "Virtual Directories" section below.
```

Namenode Connections
--------------------

The mount opens `-numConnections` connections to the namenode at start. A
request takes a connection that is not in a call and keeps it for the whole
call. A request under a directory locked by a subtree operation (a recursive
delete, a directory rename, a quota recalculation) waits inside the client
until the operation finishes, which can take minutes on a large tree, and its
connection stays busy for that long.

When every connection is busy the mount opens one more, up to
`-numExtraConnections` on top of `-numConnections`; at that limit a request
waits until a connection frees. With `-numConnections 3` and the default
`-numExtraConnections 20` the mount uses at most 23 connections. Each
addition is logged at INFO:

```
All 3 connectors are busy, added one: 4 of at most 23
```

An added connection stays open until the mount exits. The namenode closes
idle connections only once it holds `ipc.client.idlethreshold` (4000) of
them, so size the limit with the number of mounts in mind.
`-numExtraConnections 0` turns adding connections off.

Memory
------

The mount keeps one node in memory for every file and directory the kernel
holds, and the kernel holds everything a program has looked up until the
kernel itself runs short of memory. That memory is charged to the container
of the program, so the mount's own container can run out first.

At start the mount reads its container's memory limit and sets the Go soft
memory limit to 65% of it. `GOMEMLIMIT` in the environment overrides this.
Without a container limit and without `GOMEMLIMIT` nothing below applies.

While the live heap is above `-evictNodesMemoryPercent` (60) of the soft
limit, the mount asks the kernel to give up files that are not open, the
oldest first, up to 2000 every half second. A program that uses such a file again
costs one more request to the namenode. Entries of a directory listing that no
program has looked up yet are dropped at once, and listings keep none while
the heap is above the mark.

Directories are never given up this way: the kernel would also drop the
directory's name, and a process whose working directory it is would get
`ENOENT` from `getcwd()`. A directory node stays until the kernel forgets it
on its own, so the number of directories the kernel holds at once is limited
by the memory of the mount's container, at about 700 bytes each.

If the live heap still passes `-refuseNodesMemoryPercent` (90), requests that
need a new node fail with `ENOMEM`: a lookup of an entry the mount does not
hold, a directory listing, create and mkdir. Open files and entries the mount
already holds keep working. The mount accepts new entries again once the live
heap is back below `-evictNodesMemoryPercent`.

Entries of a directory listing that no program has looked up yet are kept
for `-cacheListingAttrsSecs` (60), at most `-maxUnreferencedNodes` (400000)
of them, about 240 MB when all are in use.

Every minute the mount logs its node counts at INFO:

```
Nodes: unreferenced=0 files=1204 dirs=87 heapLive=48211456 heapLimit=697932185 evicting=false refusing=false refused=0 forgotten=3020 fileEvictions=0 outOfMemory=0
```

Virtual Directories
-------------------

The `-virtualDirectories` flag lets the mount surface entries from outside the
mounted source directory as synthetic directories at the mount root. The
synthetic tree is a **curated allowlist**: only the paths listed in the spec
are visible, regardless of what else exists in the backend under the same
prefix.

This is useful when a mount is rooted at one HopsFS project (`-srcDir`) but
needs read access to specific datasets from other projects, without
re-mounting at a wider scope.

### Spec formats

**Compact** (one or more semicolon-separated entries):

```
<name>:<backend-root>:<path>[,<path>...][;<name>:<backend-root>:<path>...]
```

**JSON array**:

```json
[{"name":"<name>","paths":["<path>","..."],"backendRoot":"<root>"}, ...]
```

### Example

A user mounts their own project but wants read access to specific shared
datasets from two other projects:

```bash
./hopsfs-mount \
  -srcDir=/Projects/MyProject \
  -virtualDirectories='shared-datasets:/Projects:projectA/datasetA,projectB/datasetB' \
  rpc.namenode.service.consul:8020 /mnt/hopsfs
```

The mount root will contain:

- all entries under `/Projects/MyProject` (the real backend contents)
- plus `shared-datasets/`, a synthetic directory containing:
  - `projectA/datasetA/` → resolves to backend `/Projects/projectA/datasetA`
  - `projectB/datasetB/` → resolves to backend `/Projects/projectB/datasetB`

Intermediate path segments are surfaced as synthetic branches automatically;
in the example above, `projectA/` and `projectB/` appear as synthetic
directories on the way to the configured leaves.

### Semantics

- The synthetic tree is **read-only**. `Mkdir`, `Create`, `Remove`, `Rename`,
  and `Setattr` on synthetic nodes return `EPERM`.
- Operations *inside* a configured leaf (e.g. inside `datasetA/`) behave as
  normal HopsFS operations, subject to backend permissions.
- Backend entries that exist under `<backend-root>` but are not listed in the
  spec are **invisible** through the synthetic tree.
- If a real entry already exists at `<srcDir>/<name>`, the real entry shadows
  the virtual entry of the same name.
- Renaming a configured virtual-root name (e.g. `mv shared-datasets foo`)
  returns `EPERM` — the name is reserved by configuration.

Testing
-------

Run the test suite locally with:

```bash
make test
```

Run the test suite inside Kubernetes with:

```bash
make test-kubernetes
```

`make test-kubernetes` builds and pushes
`dockerlocal:5000/hopsfs_mount:3.4.3.3-EE-SANPSHOT`, then starts a pod that
pulls `registry.service.consul:30443/hopsfs_mount:3.4.3.3-EE-SANPSHOT` and
runs the tests inside the cluster using the mounted HopsFS certificates.

To point the integration tests at a different HDFS namenode, set
`NAMENODE_ADDRESS` before running `make test-kubernetes`, for example:

```bash
NAMENODE_ADDRESS=10.0.0.42:8020 make test-kubernetes
```

To run only the tests declared in a single file, set `TEST_FILE`:

```bash
TEST_FILE=internal/hopsfsmount/VirtualRoot_test.go make test-kubernetes
```

The Kubernetes helper uses `rpc.namenode.service.consul:8020` by default and
the PEM material from `namenode-hopsfs-crypto-material`:

```bash
KUBECONFIG=/path/to/kubeconfig make test-kubernetes
```

Set `KUBECONFIG` to the kubeconfig file for your cluster before running the
command.

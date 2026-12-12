# CV-003 read-only device identity

The direct inventory reads the kernel WWID and the unit serial reported by cached SCSI VPD page 0x80. Where the kernel also exposes a decoded serial attribute, both reports must agree. The inventory keeps tape drive and changer roles separate, and distinguishes complete, missing, partial, unavailable, malformed and contradictory serial evidence. A complete reported serial requires consistent evidence on every path in its WWID group. Worker inventory uses the existing wire schema, which carries WWIDs and path facts. The grouped Worker result reports serial evidence as missing.

To capture live node94 evidence, use the plain inventory command and record WWID, serial status, serial, kernel name and SCSI address for each authorized device.

```sh
go build -o /tmp/cryovaultctl ./cmd/cryovaultctl
/tmp/cryovaultctl inventory
```

Compare independent observations with a known device baseline using `CompareDeviceBinding`. A matching WWID and serial with changed aliases reports path drift, and a prior alias seen on another WWID reports path reassignment. If a current candidate path shares a kernel name or SCSI address with a different device, it reports an identity conflict. The address check covers both tape and changer classes. Incomplete or conflicting identity remains a review item. Hardware I/O still requires the HAL admission checks.

`cryovaultctl device compare < binding.json` compares a reviewed binding against the current local sysfs inventory. Use a baseline captured and checked separately from the live scan. A binding includes `role` (`tape` or `changer`), `wwid`, `unit_serial`, and a `paths` array of `kernel_name` plus `scsi_address` pairs. It outputs a JSON comparison report with the observed identity and added or missing paths.

```sh
go test -race -count=20 ./internal/resource
```

The tests cover sysfs VPD parsing, complete multipath groups, missing evidence, malformed pages, path drift and conflicting device names. Live reboot, FC path-change and stable element-address evidence remain separate AT-001 checks. [Linux SCSI sysfs](https://kernel.googlesource.com/pub/scm/linux/kernel/git/torvalds/linux/%2B/refs/heads/master/drivers/scsi/scsi_sysfs.c)

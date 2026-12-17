#!/bin/sh
# Entry point of `just bench-cmd` in the container: profiled API command, profile readable from the host.
node --cpu-prof --cpu-prof-dir=/prof --import /bench/probe.ts src/main.ts "$@"
s=$?
chmod a+r /prof/*.cpuprofile 2>/dev/null
exit $s

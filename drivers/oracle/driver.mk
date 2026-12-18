# oracle fragment for the root Makefile (see the driver-fragment contract there).

# -L: a failed login exits 1 instead of 0, so the probe waits until the ORCL PDB opens (ORA-01109).
PROBE.oracle = docker exec oracle-23c bash -c "echo 'SELECT 1 FROM dual;' | sqlplus -s -L system/secret1234@//localhost:1521/ORCL"

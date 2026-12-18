# mssql fragment for the root Makefile (see the driver-fragment contract there).

PROBE.mssql = docker exec olake-mssql /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P 'Password!123' -C -b -Q "IF NOT EXISTS (SELECT 1 FROM sys.dm_exec_sessions WHERE program_name LIKE N'SQLAgent%') THROW 50000, N'SQL Server Agent is not running', 1"

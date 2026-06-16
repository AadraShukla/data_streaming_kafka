Diagnose and fix Windows-specific setup issues for this PySpark + Kafka project.

Run each check in order and fix any failures found:

1. **Java (must be 64-bit)**
   ```
   java -version
   ```
   Must say "64-Bit Server VM". If 32-bit, instruct user to install a 64-bit JDK (Temurin 17 from adoptium.net).

2. **winutils.exe** — check the file is a valid PE binary (magic bytes must be `4D 5A`):
   ```powershell
   $b = [System.IO.File]::ReadAllBytes("C:\hadoop\bin\winutils.exe")
   "winutils: {0:X2} {1:X2} ({2} bytes)" -f $b[0], $b[1], $b.Length
   ```
   If missing or not `4D 5A`, re-download:
   ```powershell
   Invoke-WebRequest 'https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.6/bin/winutils.exe' -OutFile 'C:\hadoop\bin\winutils.exe' -UseBasicParsing
   ```

3. **hadoop.dll** — same check. Re-download from same repo if invalid:
   ```powershell
   Invoke-WebRequest 'https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.6/bin/hadoop.dll' -OutFile 'C:\hadoop\bin\hadoop.dll' -UseBasicParsing
   ```

4. **HADOOP_HOME env var** — must be set to `C:\hadoop`:
   ```powershell
   $env:HADOOP_HOME
   ```

5. **JAVA_TOOL_OPTIONS** — must contain `-Djava.library.path=C:\hadoop\bin` so the JVM finds `hadoop.dll` at startup:
   ```powershell
   $env:JAVA_TOOL_OPTIONS
   ```

6. **Docker**:
   ```
   docker ps
   ```
   If Docker isn't running, instruct user to start Docker Desktop.

7. **winutils self-test** — run a quick command to confirm it executes correctly:
   ```
   C:\hadoop\bin\winutils.exe ls C:\hadoop\bin
   ```
   Should list directory contents without errors.

Report each check as PASS or FAIL, apply fixes for any failures, then advise the user to re-run `start.bat`.

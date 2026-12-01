"""This script is used to wrap the command for the scheduler to submit and run

It is used by the ssh scheduler to submit jobs to remote servers
and print the pid of the job to stdout.
The real command is run in a subprocess without waiting for the results.

The script is executed by the scheduler, not the user. And it's not imported
by xqute directly.

Find a way to pass envs?
"""

import os
import sys
import time
import subprocess
from tempfile import TemporaryFile

if __name__ == "__main__":  # pragma: no cover
    server, cwd, *cmds = sys.argv[1:]

    with TemporaryFile() as stdout, TemporaryFile() as stderr:
        proc = subprocess.Popen(
            cmds,
            cwd=cwd,
            stdout=stdout,
            stderr=stderr,
            preexec_fn=os.setpgrp,
        )
        sys.stdout.write(f"{proc.pid}@{server}")
        sys.stdout.flush()
        # wait for a while to make sure the process is running
        time.sleep(0.1)
        rc = proc.poll()
        if rc is None or rc == 0:
            # still running or already finished
            sys.exit(0)
        stdout.seek(0)
        stderr.seek(0)
        sys.stderr.write(
            f"STDOUT: {stdout.read().decode()}\nSTDERR: {stderr.read().decode()}"
        )
        sys.exit(rc)

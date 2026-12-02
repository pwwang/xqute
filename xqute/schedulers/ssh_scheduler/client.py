from __future__ import annotations

import os
import sys
import asyncio
from pathlib import Path
from panpath import PanPath
from tempfile import gettempdir
from typing import Any

from ...utils import close_subprocess


class SSHClient:
    def __init__(
        self,
        ssh: str,
        server: str,
        port: int | None = None,
        user: str | None = None,
        keyfile: str | None = None,
        ctrl_persist: int = 600,  # seconds
        ctrl_dir: str | Path = gettempdir(),
    ):
        self.ssh = ssh
        self.server = server
        self.port = port
        self.user = user
        self.keyfile = keyfile
        self.ctrl_persist = ctrl_persist
        port = port or 22
        if user:
            self.name = f"{user}@{server}:{port}"
        else:
            self.name = f"{server}:{port}"
        self.ctrl_file = PanPath(ctrl_dir) / f"ssh-{self.name}.sock"
        self._conn_lock = asyncio.Lock()

    @property
    async def is_connected(self):
        return await self.ctrl_file.a_exists()

    async def connect(self):
        """Make sure the server is alive"""
        if await self.is_connected:
            return

        async with self._conn_lock:
            command = [
                self.ssh,
                "-o",
                "ControlMaster=auto",
                "-o",
                f"ControlPath={self.ctrl_file}",
                "-o",
                f"ControlPersist={self.ctrl_persist}",
            ]
            if self.port:
                command.extend(["-p", str(self.port)])
            if self.keyfile:
                command.extend(["-i", str(self.keyfile)])
            if self.user:
                command.extend([f"{self.user}@{self.server}", "true"])
            else:
                command.extend([self.server, "true"])

            proc = await asyncio.create_subprocess_exec(*command)
            try:
                await proc.wait()

                if proc.returncode != 0 or not await self.is_connected:
                    raise RuntimeError(
                        f"Failed to connect to SSH server: {self.server}"
                    )
            finally:
                close_subprocess(proc)

    async def disconnect(self):
        if await self.is_connected:
            await self.ctrl_file.a_unlink()

    async def create_proc(self, *cmds: Any):
        cmds = map(str, cmds)
        command = [
            self.ssh,
            "-o",
            f"ControlPath={self.ctrl_file}",
        ]
        if self.port:  # pragma: no cover
            command.extend(["-p", str(self.port)])
        if self.keyfile:
            command.extend(["-i", str(self.keyfile)])
        if self.user:
            command.extend([f"{self.user}@{self.server}", *cmds])
        else:
            command.extend([self.server, *cmds])

        return await asyncio.create_subprocess_exec(
            *command,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

    async def run(self, *cmds: Any) -> int:
        proc = await self.create_proc(*cmds)
        try:
            return await proc.wait()
        finally:
            close_subprocess(proc)

    async def submit(
        self,
        *cmds: Any,
        cwd: str | Path = None,
    ) -> tuple[int, bytes, bytes]:
        """Submit a job to SSH, get the pid of the job on the remote server"""
        submitter = Path(__file__).parent.resolve() / "submitter.py"
        proc = await self.create_proc(
            sys.executable,
            submitter,
            self.name,
            cwd or os.getcwd(),
            *cmds,
        )
        try:
            stdout, stderr = await proc.communicate()
            return proc.returncode, stdout, stderr
        finally:
            close_subprocess(proc)

    async def kill(self, pid: str):
        """Kill a job on SSH"""
        await self.run("kill", "-9", f"{pid}")

    async def is_running(self, pid: str) -> bool:
        return await self.run("kill", "-0", pid) == 0

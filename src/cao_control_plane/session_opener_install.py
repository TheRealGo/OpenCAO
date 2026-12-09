"""Install the on-demand macOS URL handler for one local CAO installation."""

from __future__ import annotations

import os
import plistlib
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from . import session_opener
from .config import Settings

_BUNDLE_ID = "dev.opencao.dashboard.session-opener"
_REGISTER = """ObjC.import('CoreServices');
function run(paths) {
  const status = $.LSRegisterURL($.NSURL.fileURLWithPath(paths[0]), true);
  if (status !== 0) throw new Error('Could not register CAO Session Opener');
}"""


def install_session_opener(config: Path | None) -> Path:
    if sys.platform != "darwin":
        raise ValueError("The Dashboard session opener requires macOS.")
    database = Settings.load(config, prepare_directories=False).database_path.resolve(strict=True)
    applications = Path.home() / "Applications"
    applications.mkdir(exist_ok=True)
    target = applications / "CAO Session Opener.app"
    build_session_opener(target, database)
    return target


def build_session_opener(target: Path, database: Path) -> None:
    """Install and register an owned bundle without replacing another application."""
    if target.is_symlink():
        raise ValueError("Refusing to replace a symlink at the application destination.")
    if target.exists():
        with (target / "Contents/Info.plist").open("rb") as handle:
            if plistlib.load(handle).get("CFBundleIdentifier") != _BUNDLE_ID:
                raise ValueError("Another application already uses this destination.")
    source = Path(__file__).parent / "macos" / "session-opener.applescript"
    with tempfile.TemporaryDirectory(dir=target.parent, prefix=".cao-opener-") as directory:
        stage = Path(directory) / target.name
        previous = Path(directory) / "previous.app"
        subprocess.run(["/usr/bin/osacompile", "-o", str(stage), str(source)], check=True)
        plist = stage / "Contents/Info.plist"
        with plist.open("rb") as handle:
            info = plistlib.load(handle)
        info.update(
            CFBundleIdentifier=_BUNDLE_ID,
            CFBundleName="CAO Session Opener",
            CFBundleURLTypes=[
                {"CFBundleURLName": _BUNDLE_ID, "CFBundleURLSchemes": ["cao-session"]}
            ],
            LSUIElement=True,
            CAOPython=sys.executable,
            CAOArguments=[
                "-E",
                "-P",
                "-m",
                session_opener.__name__,
                "--app",
                str(database),
                shutil.which("claude") or "",
            ],
            LSEnvironment={
                k: os.environ[k] for k in ("CODEX_HOME", "CLAUDE_CONFIG_DIR") if os.environ.get(k)
            },
        )
        with plist.open("wb") as handle:
            plistlib.dump(info, handle)
        subprocess.run(["/usr/bin/codesign", "--force", "--sign", "-", str(stage)], check=True)
        if target.exists():
            target.rename(previous)
        try:
            stage.rename(target)
            subprocess.run(
                ["/usr/bin/osascript", "-l", "JavaScript", "-e", _REGISTER, str(target)],
                check=True,
            )
        except BaseException:
            if target.exists():
                target.rename(stage)
            if previous.exists():
                previous.rename(target)
            raise

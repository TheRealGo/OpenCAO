"""Keep host ownership out of the standard setuptools source archive."""

import tarfile
from pathlib import Path

from setuptools import setup
from setuptools.command.sdist import sdist


def anonymous(member):
    member.uid = member.gid = 0
    member.uname = member.gname = ""
    # tar.add creates fresh headers. Never inherit extended ownership fields.
    member.pax_headers = {}
    return member


class AnonymousSdist(sdist):
    def make_archive(self, base_name, format, root_dir=None, base_dir=None, **kwargs):
        if format != "gztar" or root_dir is not None or not base_dir:
            raise ValueError("Expected the standard setuptools gztar source tree")
        target = Path(base_name + ".tar.gz")
        if not self.dry_run:
            target.parent.mkdir(parents=True, exist_ok=True)
            with tarfile.open(target, "w:gz", format=tarfile.PAX_FORMAT) as archive:
                archive.add(base_dir, filter=anonymous)
        return str(target)


setup(cmdclass={"sdist": AnonymousSdist})

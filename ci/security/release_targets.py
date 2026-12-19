"""The release targets, read from their one owner, .github/release-targets.json: each architecture this
repository builds and ships, with its runner. Every script that covers the targets reads them here.
Same file in both repositories."""
import json, os

FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", ".github", "release-targets.json")

def archs():
    """The architectures, in the file's order."""
    with open(FILE) as f:
        return tuple(t["arch"] for t in json.load(f))

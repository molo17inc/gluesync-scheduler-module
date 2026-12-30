"""The pipeline reads the version and the channel from a release tag (CLAUDE.md, "Releasing").

The patterns are taken from the CI files themselves, so a change there is checked against the tags in use.
"""
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
LINUX_CI = (ROOT / ".gitlab-ci.yml").read_text(encoding="utf-8")
WINDOWS_CI = (ROOT / "ci" / "windows-deploy-template.yml").read_text(encoding="utf-8")

VERSION_PATTERNS = {
    "linux image": re.findall(r"""TAGPART=\$\(echo "\$CI_COMMIT_TAG" \| grep -oE '([^']+)'\)""", LINUX_CI),
    "catalog": re.findall(r"""MODULE_VERSION=\$\(echo "\$CI_COMMIT_TAG" \| grep -oE '([^']+)'\)""", LINUX_CI),
    "windows image": re.findall(r"""\[regex\]::Match\(\$env:CI_COMMIT_TAG, '([^']+)'\)""", WINDOWS_CI),
}

TAGS = [
    ("tag-v0.0.336", "0.0.336", "ALPHA"),
    ("beta-v0.1.80", "0.1.80", "BETA"),
    ("release-0.3.9", "0.3.9", "GA"),
    ("release-2026.1.10", "2026.1.10", "GA"),
    ("release-2027.1.0", "2027.1.0", "GA"),
    ("release-2027.12.345", "2027.12.345", "GA"),
]


@pytest.mark.parametrize("job", VERSION_PATTERNS)
@pytest.mark.parametrize("tag, version, _channel", TAGS)
def test_the_version_is_read_from_the_tag(job, tag, version, _channel):
    patterns = VERSION_PATTERNS[job]
    assert len(patterns) == 1, f"{job}: the line that reads the version from the tag was not found once"
    # grep -E, .NET and Python agree on these characters; anything else needs a check of its own.
    assert re.fullmatch(r"[\[\]0-9\\.+*()-]+", patterns[0]), f"{job}: the pattern uses more than plain digits and dots"
    match = re.search(patterns[0], tag)
    assert match is not None
    assert match.group(0) == version


def _linux_channels():
    """{prefix: channel} for each job of .gitlab-ci.yml that sets RELEASE_TYPE."""
    jobs = re.split(r"^(?=\S[^\n]*:\s*$)", LINUX_CI, flags=re.MULTILINE)
    channels = [dict(re.findall(r'"\$CI_COMMIT_TAG" == ([a-z]+-)\* \]\]; then\n\s+RELEASE_TYPE="(\w+)"', job)) for job in jobs]
    return [prefixes for prefixes in channels if prefixes]


def _windows_channels():
    return dict(re.findall(r"CI_COMMIT_TAG -match '\^([a-z]+-)'\) \{\n\s+\$env:RELEASE_TYPE = '(\w+)'", WINDOWS_CI))


@pytest.mark.parametrize("tag, _version, channel", TAGS)
def test_the_channel_is_read_from_the_prefix(tag, _version, channel):
    jobs = [*_linux_channels(), _windows_channels()]
    assert len(jobs) == 3, "deploy-linux, the catalog job and the Windows job each set the channel"
    for prefixes in jobs:
        assert [found for prefix, found in prefixes.items() if tag.startswith(prefix)] == [channel]

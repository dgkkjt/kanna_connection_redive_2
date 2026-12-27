"""Change markers shared by the Bot and WebUI event loops."""
from itertools import count

_versions = count(1)
notice_versions = {}
report_versions = {}


def notice_changed(group_id):
    notice_versions[int(group_id)] = next(_versions)


def report_changed(group_id):
    report_versions[int(group_id)] = next(_versions)

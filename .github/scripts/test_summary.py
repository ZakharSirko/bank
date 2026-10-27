"""Markdown summary of a module's Surefire/Failsafe reports for $GITHUB_STEP_SUMMARY.

python3 .github/scripts/test_summary.py <module>
"""
import glob
import sys
import xml.etree.ElementTree as ET

module = sys.argv[1]
totals = {"tests": 0, "failures": 0, "errors": 0, "skipped": 0}
failed = []
for path in sorted(glob.glob(f"{module}/target/surefire-reports/TEST-*.xml") + glob.glob(f"{module}/target/failsafe-reports/TEST-*.xml")):
    suite = ET.parse(path).getroot()
    for key in totals:
        totals[key] += int(suite.get(key, 0))
    for case in suite.iter("testcase"):
        if case.find("failure") is not None or case.find("error") is not None:
            failed.append(f"{case.get('classname', '').rsplit('.', 1)[-1]}.{case.get('name')}")

ok = totals["failures"] == 0 and totals["errors"] == 0
print(f"### {'✅' if ok else '❌'} {module}")
print()
print("| Tests | Failures | Errors | Skipped |")
print("|---|---|---|---|")
print(f"| {totals['tests']} | {totals['failures']} | {totals['errors']} | {totals['skipped']} |")
if failed:
    print()
    print("Failed:")
    for name in failed:
        print(f"- `{name}`")
if totals["tests"] == 0:
    print()
    print("No test reports found (the build may have failed before the tests).")

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


class GateTests(unittest.TestCase):
    def run_gate(self, event='push', ref_type='branch', branch='feature/work',
                 pulls=None, runs=None, api_error=False, runs_error=False,
                 raw_pulls=None, raw_runs=None, detail=None, detail_error=False,
                 wait_seconds='0', poll_seconds='0', runs_sequence=None):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            gh = root / 'gh'
            gh.write_text('''#!/usr/bin/env python3
import json, os, sys
with open(os.environ['TEST_API_ARGS'], 'a') as f:
    f.write(json.dumps(sys.argv[1:])+'\\n')
kind = 'RUNS' if sys.argv[4].endswith('/runs') else ('DETAIL' if '/pulls/' in sys.argv[4] else 'PULLS')
sequence = os.environ.get('TEST_RUNS_SEQUENCE')
if kind == 'RUNS' and sequence:
    path = os.environ['TEST_RUNS_SEQUENCE_FILE']
    index = int(open(path).read()) if os.path.exists(path) else 0
    values = json.loads(sequence)
    print(json.dumps(values[min(index, len(values) - 1)]))
    open(path, 'w').write(str(index + 1))
else:
    print(os.environ['TEST_'+kind])
sys.exit(int(os.environ['TEST_'+kind+'_EXIT']))
''')
            gh.chmod(0o755)
            output = root / 'output'
            env = dict(os.environ, GITHUB_EVENT_NAME=event, GITHUB_REF_TYPE=ref_type,
                       GITHUB_REF_NAME=branch, GITHUB_REPOSITORY='owner/repo',
                       GITHUB_REPOSITORY_OWNER='owner', GITHUB_SHA='candidate',
                       GITHUB_OUTPUT=str(output),
                       TEST_PULLS=json.dumps(pulls or [[]]) if raw_pulls is None else raw_pulls,
                       TEST_RUNS=json.dumps([{'workflow_runs': runs or []}]) if raw_runs is None else raw_runs,
                       TEST_RUNS_SEQUENCE=json.dumps(runs_sequence) if runs_sequence is not None else '',
                       TEST_RUNS_SEQUENCE_FILE=str(root / 'runs-sequence-index'),
                       TEST_PULLS_EXIT='1' if api_error else '0',
                       TEST_DETAIL=json.dumps(detail if detail is not None else dict(self.pr(), mergeable=True, base={'sha': 'base'})),
                       TEST_DETAIL_EXIT='1' if detail_error else '0',
                       TEST_RUNS_EXIT='1' if runs_error else '0', TEST_API_ARGS=str(root / 'args'),
                       CI_TEST_GATE_PR_RUN_WAIT_SECONDS=wait_seconds,
                       CI_TEST_GATE_PR_RUN_POLL_SECONDS=poll_seconds)
            env['PATH'] = str(root) + os.pathsep + env['PATH']
            subprocess.run(['bash', str(Path(__file__).with_name('ci-test-gate.sh'))],
                           env=env, check=True, capture_output=True)
            if event == 'push' and ref_type == 'branch' and branch != 'main':
                calls = [json.loads(line) for line in (root / 'args').read_text().splitlines()]
                self.assertEqual(calls[0], ['api', '--method', 'GET', 'repos/owner/repo/pulls',
                                 '-f', 'state=open', '-f', 'head=owner:' + branch, '--paginate', '--slurp'])
                if len(calls) >= 2:
                    self.assertEqual(calls[1], ['api', '--method', 'GET', 'repos/owner/repo/pulls/7'])
                for call in calls[2:]:
                    self.assertEqual(call, ['api', '--method', 'GET',
                                     'repos/owner/repo/actions/workflows/test.yml/runs', '-f',
                                     'event=pull_request', '-f', 'head_sha=candidate', '--paginate', '--slurp'])
            else:
                self.assertFalse((root / 'args').exists())
            return output.read_text().strip()

    def pr(self, **changes):
        head = dict(repo={'full_name': 'owner/repo'}, ref='feature/work', sha='candidate')
        head.update(changes)
        return {'number': 7, 'state': 'open', 'head': head}

    def workflow(self, **changes):
        run = dict(event='pull_request', head_sha='candidate', head_branch='feature/work',
                   head_repository={'full_name': 'owner/repo'}, status='in_progress',
                   conclusion=None, pull_requests=[{'number': 7, 'base': {'sha': 'base'}}])
        run.update(changes)
        return run

    def test_exact_open_head_requires_confirmed_pr_run(self):
        for status in ['queued', 'in_progress', 'completed']:
            with self.subTest(status=status):
                self.assertEqual(self.run_gate(pulls=[[], [self.pr()]],
                                 runs=[self.workflow(status=status, conclusion='success' if status == 'completed' else None)]), 'run_tests=false')

    def test_delayed_pr_run_suppresses_duplicate_push_tests(self):
        self.assertEqual(self.run_gate(
            pulls=[[self.pr()]],
            runs_sequence=[[{'workflow_runs': []}], [{'workflow_runs': [self.workflow()]}]],
            wait_seconds='30', poll_seconds='0'), 'run_tests=false')

    def test_conflicted_pr_without_run_keeps_push_tests(self):
        self.assertEqual(self.run_gate(pulls=[[self.pr()]]), 'run_tests=true')

    def test_unsuitable_runs_keep_push_tests(self):
        cases = [dict(event='push'), dict(head_sha='old'), dict(head_branch='other'),
                 dict(head_repository={'full_name': 'fork/repo'}), dict(pull_requests=[]),
                 dict(pull_requests=[{'number': 8}]), dict(status='waiting'),
                 *[dict(status='completed', conclusion=c) for c in ['failure', 'cancelled', 'skipped', 'action_required']]]
        for changes in cases:
            with self.subTest(changes=changes):
                self.assertEqual(self.run_gate(pulls=[[self.pr()]], runs=[self.workflow(**changes)]), 'run_tests=true')

    def test_conflict_unknown_or_changed_base_keeps_tests(self):
        passed = self.workflow(status='completed', conclusion='success')
        for mergeable in [False, None]:
            with self.subTest(mergeable=mergeable):
                detail = dict(self.pr(), mergeable=mergeable, base={'sha': 'base'})
                self.assertEqual(self.run_gate(pulls=[[self.pr()]], detail=detail, runs=[passed]), 'run_tests=true')
        detail = dict(self.pr(), mergeable=True, base={'sha': 'new-base'})
        self.assertEqual(self.run_gate(pulls=[[self.pr()]], detail=detail, runs=[passed]), 'run_tests=true')
        detail = dict(self.pr(sha='changed'), mergeable=True, base={'sha': 'base'})
        self.assertEqual(self.run_gate(pulls=[[self.pr()]], detail=detail, runs=[passed]), 'run_tests=true')

    def test_no_pr_or_different_head_runs(self):
        candidates = [[], [self.pr(sha='old')], [self.pr(ref='other')],
                      [self.pr(repo={'full_name': 'fork/repo'})], [dict(self.pr(), state='closed')]]
        for pulls in candidates:
            with self.subTest(pulls=pulls):
                self.assertEqual(self.run_gate(pulls=[pulls], runs=[self.workflow()]), 'run_tests=true')

    def test_api_failure_runs(self):
        self.assertEqual(self.run_gate(api_error=True), 'run_tests=true')
        self.assertEqual(self.run_gate(pulls=[[self.pr()]], runs_error=True), 'run_tests=true')
        self.assertEqual(self.run_gate(pulls=[[self.pr()]], detail_error=True), 'run_tests=true')

    def test_malformed_response_runs(self):
        self.assertEqual(self.run_gate(raw_pulls='not JSON'), 'run_tests=true')
        self.assertEqual(self.run_gate(pulls=[[self.pr()]], raw_runs='not JSON'), 'run_tests=true')

    def test_gate_failure_falls_back_to_matrix(self):
        source = (Path(__file__).parents[1] / '.github/workflows/test.yml').read_text()
        self.assertIn("if: always() && (needs.changes.result != 'success' || needs.changes.outputs.run_tests != 'false')", source)
        self.assertIn("group: test-${{ github.event_name }}-${{ github.ref }}", source)
        self.assertIn("cancel-in-progress: ${{ github.ref_type != 'tag' }}", source)
        self.assertIn('actions: read', source)

    def test_required_events_always_run(self):
        for args in [dict(event='pull_request'), dict(event='workflow_dispatch'),
                     dict(branch='main'), dict(ref_type='tag', branch='v1.0.0')]:
            with self.subTest(args=args):
                self.assertEqual(self.run_gate(pulls=[[self.pr()]], runs=[self.workflow()], **args), 'run_tests=true')


if __name__ == '__main__':
    unittest.main()

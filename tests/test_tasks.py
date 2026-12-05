from itertools import product
from unittest import TestCase

from forge.tasks import InvalidTaskTransition, Task, TaskState


class TaskTests(TestCase):
    def test_new_tasks_start_queued_and_have_distinct_ids(self):
        first = Task()
        second = Task()
        self.assertEqual(first.state, TaskState.QUEUED)
        self.assertNotEqual(first.id, second.id)

    def test_successful_execution_preserves_identity(self):
        queued = Task()
        provisioning = queued.transition_to(TaskState.PROVISIONING)
        running = provisioning.transition_to(TaskState.RUNNING)
        completed = running.transition_to(TaskState.COMPLETED)

        self.assertEqual(completed.id, queued.id)
        self.assertEqual(completed.state, TaskState.COMPLETED)
        self.assertEqual(queued.state, TaskState.QUEUED)

    def test_lifecycle_rules_cover_every_state_pair(self):
        allowed = {
            (TaskState.QUEUED, TaskState.PROVISIONING),
            (TaskState.QUEUED, TaskState.CANCELLED),
            (TaskState.PROVISIONING, TaskState.CANCELLED),
            (TaskState.RUNNING, TaskState.CANCELLED),
            (TaskState.PROVISIONING, TaskState.RUNNING),
            (TaskState.PROVISIONING, TaskState.FAILED),
            (TaskState.RUNNING, TaskState.COMPLETED),
            (TaskState.RUNNING, TaskState.FAILED),
        }
        for current, target in product(TaskState, repeat=2):
            with self.subTest(current=current, target=target):
                task = Task(state=current)
                if (current, target) in allowed:
                    self.assertEqual(task.transition_to(target).state, target)
                else:
                    with self.assertRaises(InvalidTaskTransition) as error:
                        task.transition_to(target)
                    self.assertEqual(error.exception.current, current)
                    self.assertEqual(error.exception.target, target)
                self.assertEqual(task.state, current)

    def test_transition_rejects_raw_strings(self):
        with self.assertRaises(TypeError):
            Task().transition_to("provisioning")

    def test_constructor_rejects_raw_state_strings(self):
        with self.assertRaises(TypeError):
            Task(state="queued")

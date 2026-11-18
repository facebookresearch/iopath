# Copyright (c) Meta Platforms, Inc. and affiliates. All Rights Reserved.

import asyncio
import logging
from unittest.mock import MagicMock, patch

from iopath.common import event_logger as event_logger_module
from iopath.common.event_logger import EventLogger
from iopath.common.operation_logging import OperationLogger, sanitized_operation_logging
from iopath.fb.manifold import ManifoldChunkReadIO, ManifoldPathHandler
from later.unittest import TestCase


class OperationLoggingTest(TestCase):
    async def test_legacy_diagnostics_retain_fields_and_source_attribution(
        self,
    ) -> None:
        journal = OperationLogger("iopath.legacy")
        with self.assertLogs("iopath.legacy", level="WARNING") as captured:
            journal.warning("legacy %s", "details", extra={"owner": "legacy"})
        self.assertEqual(captured.records[0].getMessage(), "legacy details")
        self.assertEqual(captured.records[0].__dict__["owner"], "legacy")
        self.assertEqual(
            captured.records[0].funcName,
            "test_legacy_diagnostics_retain_fields_and_source_attribution",
        )

    async def test_successful_upload_survives_sink_failure_without_legacy_latency_mutation(
        self,
    ) -> None:
        handler = ManifoldPathHandler()
        handler.start_time = 12.0

        def failing_sink(_event: str) -> None:
            raise RuntimeError("sink unavailable")

        with (
            patch.object(handler, "_get_client") as get_client,
            sanitized_operation_logging(failing_sink),
        ):
            result = await asyncio.to_thread(
                handler._copy_from_local,
                "local.mp4",
                "manifold://bucket/flat/output.mp4",
            )
        self.assertTrue(result)
        get_client.return_value.sync_put.assert_called_once()
        self.assertEqual(handler.start_time, 12.0)

    async def test_concurrent_legacy_event_retains_payload_and_sampling(self) -> None:
        logger = EventLogger()
        logger.sample_counts = {}
        ready = asyncio.Event()
        done = asyncio.Event()
        observations = []

        async def prepared() -> None:
            with sanitized_operation_logging(observations.append):
                logger.add_keys({"op": "prepared", "path": "secret"})
                ready.set()
                await done.wait()
                logger.log_event()

        async def legacy() -> None:
            await ready.wait()
            logger.add_keys({"op": "legacy", "path": "legacy-path"})
            logger.log_event()
            done.set()

        with patch.object(event_logger_module, "TmetryWriter", MagicMock):
            writer = MagicMock()
            logger.add_writer(writer)
            await asyncio.gather(prepared(), legacy())
        writer.writeRecord.assert_called_once()
        record = writer.writeRecord.call_args.args[1]
        self.assertEqual(record.get_keys(), {"op": "legacy", "path": "legacy-path"})
        self.assertEqual(logger.sample_counts, {"legacy": 1})
        self.assertEqual(observations, ["io_event"])

    async def test_sanitized_event_preserves_an_inflight_legacy_event(self) -> None:
        logger = EventLogger()
        logger.sample_counts = {}
        ready = asyncio.Event()
        done = asyncio.Event()
        observations = []

        async def legacy() -> None:
            logger.add_keys({"op": "legacy", "path": "legacy-path"})
            ready.set()
            await done.wait()
            logger.log_event()

        async def prepared() -> None:
            await ready.wait()
            with sanitized_operation_logging(observations.append):
                logger.add_keys({"op": "prepared", "path": "secret"})
                logger.log_event()
            done.set()

        with patch.object(event_logger_module, "TmetryWriter", MagicMock):
            writer = MagicMock()
            logger.add_writer(writer)
            await asyncio.gather(legacy(), prepared())
        writer.writeRecord.assert_called_once()
        record = writer.writeRecord.call_args.args[1]
        self.assertEqual(record.get_keys(), {"op": "legacy", "path": "legacy-path"})
        self.assertEqual(logger.sample_counts, {"legacy": 1})
        self.assertEqual(observations, ["io_event"])

    async def test_manifold_success_and_retry_diagnostics_drop_fields(self) -> None:
        handler = ManifoldPathHandler()
        handler.start_time = 12.0
        observations = []
        with (
            patch.object(logging.Logger, "handle") as journal,
            patch.object(handler, "add_key") as add_key,
            sanitized_operation_logging(observations.append),
        ):
            client = MagicMock()
            client.sync_getFileSize.return_value = 0
            stream = ManifoldChunkReadIO(client, "secret-path", handler, chunk_size=1)
            self.assertEqual(await asyncio.to_thread(stream.read), b"")
            stream.close()
            await asyncio.to_thread(
                handler._log_io_event, "secret-path", extra_keys={"owner": "secret"}
            )
            OperationLogger(__name__).warning(
                "secret retry %s", "secret", exc_info=True, extra={"owner": "secret"}
            )
        journal.assert_not_called()
        add_key.assert_not_called()
        self.assertEqual(observations, ["io_event", "diagnostic"])
        self.assertEqual(handler.start_time, 12.0)

    async def test_sink_failure_and_nested_scope_preserve_result_and_legacy(
        self,
    ) -> None:
        outer = []

        def failing_sink(_event: str) -> None:
            raise RuntimeError("sink unavailable")

        with sanitized_operation_logging(outer.append):
            with sanitized_operation_logging(failing_sink):
                EventLogger().log_event()
                OperationLogger(__name__).error("secret")
            OperationLogger(__name__).error("secret")
        with patch.object(logging.Logger, "log") as journal:
            OperationLogger(__name__).warning("legacy %s", "details")
        journal.assert_called_once_with(
            logging.WARNING, "legacy %s", "details", stacklevel=2
        )
        self.assertEqual(outer, ["diagnostic"])

"""Small PyFlink 1.20 restore harness used by TRE-48.

Run only with the dedicated Python 3.11 integration environment. It is kept
outside the default test path because the production bundle environment does
not install the optional PyFlink client libraries.
"""

from __future__ import annotations

import argparse
import time

from pyflink.common import Types
from pyflink.common.job_client import JobClient
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream import KeyedProcessFunction, StreamExecutionEnvironment
from pyflink.datastream.connectors import NumberSequenceSource
from pyflink.datastream.state import ValueStateDescriptor


class StatefulCounter(KeyedProcessFunction):
    def __init__(
        self, descriptor: str, restored: bool, delay: float = 0.002
    ) -> None:
        self.descriptor = descriptor
        self.restored = restored
        self.delay = delay
        self.reported_restore = False

    def open(self, ctx):  # noqa: ANN001
        self.state = ctx.get_state(ValueStateDescriptor(self.descriptor, Types.INT()))

    def process_element(self, value, ctx):  # noqa: ANN001
        time.sleep(self.delay)
        current = self.state.value() or 0
        self.state.update(current + 1)
        if self.restored and current > 0 and not self.reported_restore:
            self.reported_restore = True
            yield f"RESTORED {self.descriptor} state_before={current}"


def build(
    mode: str, restore: str | None, operator_count: int
) -> StreamExecutionEnvironment:
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    env.enable_checkpointing(1000)
    values = env.from_source(
        NumberSequenceSource(1, 10**18),
        WatermarkStrategy.no_watermarks(),
        "integration-number-source",
        Types.LONG(),
    )
    descriptor_pairs = (
        ("dedup_seen", "event-dedup", "tablepulse.dedup.v1"),
        (
            "inventory_projector",
            "inventory-projector",
            "tablepulse.inventory-projector.v1",
        ),
        (
            "purchase_order_projector",
            "purchase-order-projector",
            "tablepulse.purchase-order-projector.v1",
        ),
        ("store_sales", "store-sales", "tablepulse.store-sales.v1"),
        ("menu_sales", "menu-sales", "tablepulse.menu-sales.v1"),
        ("recon_acc", "reconciliation", "tablepulse.reconciliation.v1"),
    )
    outputs = []
    for descriptor, name, uid in descriptor_pairs[:operator_count]:
        stream = values.key_by(lambda value: value % 4).process(
            StatefulCounter(descriptor, restored=restore is not None),
            output_type=Types.STRING(),
        )
        if mode == "stable":
            stream = stream.name(name).uid(uid)
        else:
            stream = stream.name(name)
        outputs.append(stream)
    # Keep the source and stateful operators running without flooding the
    # harness output. On a restored run, each operator emits one marker after
    # observing a non-zero restored ValueState.
    outputs[0].union(*outputs[1:]).print()
    return env


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("legacy", "stable"))
    parser.add_argument("--restore")
    parser.add_argument("--savepoint-dir", default="file:///tmp/tre48-savepoints")
    parser.add_argument("--operator-count", type=int, default=6)
    args = parser.parse_args()
    env = build(args.mode, args.restore, args.operator_count)
    if args.restore:
        from pyflink.java_gateway import get_gateway

        gateway = get_gateway()
        settings_class = (
            gateway.jvm.org.apache.flink.runtime.jobgraph.SavepointRestoreSettings
        )
        settings = settings_class.forPath(args.restore, False)
        # Generate the graph exactly once, then attach restore settings to the
        # graph before submitting it. Calling getStreamGraph() earlier would
        # consume the Python transformations and leave an empty job graph.
        graph = env._generate_stream_graph(
            clear_transformations=True, job_name=f"tre48-{args.mode}"
        )
        graph.setSavepointRestoreSettings(settings)
        client = JobClient(
            j_job_client=env._j_stream_execution_environment.executeAsync(graph)
        )
    else:
        client = env.execute_async(f"tre48-{args.mode}")
    for _ in range(60):
        status = str(client.get_job_status().result())
        if status.endswith("RUNNING"):
            break
        if status.endswith(("FAILED", "CANCELED", "FINISHED")):
            raise RuntimeError(f"restore harness job did not start: {status}")
        time.sleep(1)
    time.sleep(20)
    if args.restore:
        status = str(client.get_job_status().result())
        print(f"RESTORE_STATUS={status}", flush=True)
        # Restore validation only needs the running job to observe restored
        # state. Cancel the isolated local validation job after the evidence
        # is emitted; production jobs are never affected by this harness.
        client.cancel().result()
    else:
        # Stop-with-savepoint performs the checkpoint and cancellation as one
        # coordinator operation; unlike a trigger followed immediately by
        # cancel, it cannot race the source task lifecycle.
        path = client.stop_with_savepoint(False, args.savepoint_dir).result()
        print(f"SAVEPOINT={path}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

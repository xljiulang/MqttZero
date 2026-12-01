import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import importlib.util


SPEC = importlib.util.spec_from_file_location(
    "summarize_matrix",
    ROOT / "summarize-matrix.py",
)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)


def result(
    broker: str,
    delivery_rate: float,
    p99: int,
    *,
    p95: int | None = None,
    latency_valid: bool = True,
    cpu_ms: float = 100,
    rss: int = 1024,
) -> dict:
    return {
        "broker": broker,
        "publishRatePerSecond": delivery_rate,
        "deliveryRatePerSecond": delivery_rate,
        "latencyP50Milliseconds": 1,
        "latencyP95Milliseconds": p95 if p95 is not None else p99,
        "latencyP99Milliseconds": p99,
        "throughputValid": True,
        "latencyValid": latency_valid,
        "brokerResources": {
            "totalCpuMilliseconds": cpu_ms,
            "averagePercentOfOneCore": 50,
            "peakResidentBytes": rss,
            "peakPssBytes": 512,
            "peakThreadCount": 4,
        },
        "clientResources": {
            "totalCpuMilliseconds": 200,
        },
    }


class MatrixSummaryTests(unittest.TestCase):
    def test_throughput_cell_uses_median_and_one_x_gate(self) -> None:
        summary = MODULE.summarize_cell(
            "throughput",
            1,
            100,
            8192,
            3,
            {
                "mqttzero": [
                    result("mqttzero", 90, 10),
                    result("mqttzero", 100, 10),
                    result("mqttzero", 110, 10),
                ],
                "mqttnet": [
                    result("mqttnet", 90, 10),
                    result("mqttnet", 100, 10),
                    result("mqttnet", 110, 10),
                ],
            },
        )

        self.assertEqual(100, summary["brokers"]["mqttzero"]["deliveryRatePerSecond"])
        self.assertEqual(1.0, summary["deliveryThroughputRatio"])
        self.assertTrue(summary["gatePassed"])

    def test_throughput_cell_gates_only_throughput(self) -> None:
        summary = MODULE.summarize_cell(
            "throughput",
            1,
            500,
            65536,
            3,
            {
                "mqttzero": [
                    result("mqttzero", 3900, 11000, p95=10000)
                ] * 3,
                "mqttnet": [
                    result("mqttnet", 4300, 10000, p95=9000)
                ] * 3,
            },
        )

        self.assertFalse(summary["gatePassed"])
        self.assertFalse(summary["throughputGatePassed"])
        self.assertIsNone(summary["tailGatePassed"])
        self.assertFalse(summary["latencyGateEligible"])
        self.assertAlmostEqual(
            1.111,
            summary["p95Ratio"],
            places=3,
        )

    def test_latency_cell_requires_complete_sampling(self) -> None:
        summary = MODULE.summarize_cell(
            "latency",
            1,
            100,
            8192,
            3,
            {
                "mqttzero": [
                    result("mqttzero", 100, 10, latency_valid=False),
                ],
                "mqttnet": [
                    result("mqttnet", 100, 10, latency_valid=False),
                ],
            },
        )

        self.assertFalse(summary["gatePassed"])

    def test_latency_cell_uses_p99_for_formal_tail_gate(self) -> None:
        summary = MODULE.summarize_cell(
            "latency",
            1,
            1,
            8192,
            3,
            {
                "mqttzero": [
                    result("mqttzero", 100, 4, p95=3)
                ] * 3,
                "mqttnet": [
                    result("mqttnet", 100, 4, p95=3)
                ] * 3,
            },
        )

        self.assertTrue(summary["latencyGateEligible"])
        self.assertTrue(summary["tailGatePassed"])
        self.assertIsNone(summary["throughputGatePassed"])

    def test_cpu_per_1000_deliveries_normalizes_by_delivery_rate(self) -> None:
        summary = MODULE.summarize_cell(
            "throughput",
            1,
            100,
            32,
            1,
            {
                "mqttzero": [
                    result("mqttzero", 1000, 10, cpu_ms=200)
                ],
                "mqttnet": [
                    result("mqttnet", 2000, 10, cpu_ms=200)
                ],
            },
        )

        zero = summary["brokers"]["mqttzero"]
        net = summary["brokers"]["mqttnet"]
        self.assertAlmostEqual(
            200,
            zero["brokerCpuMillisecondsPer1000Deliveries"],
        )
        self.assertAlmostEqual(
            100,
            net["brokerCpuMillisecondsPer1000Deliveries"],
        )
        self.assertAlmostEqual(2.0, summary["cpuPerDeliveryRatio"])

    def test_composite_score_uses_configured_geometric_weights(self) -> None:
        score = MODULE.composite_score(
            throughput_ratio=1.2,
            cpu_delivery_ratio=0.8,
            p99_ratio=0.9,
            rss_ratio=0.95,
        )

        expected = (
            1.2**0.35
            * (1 / 0.8) ** 0.30
            * (1 / 0.9) ** 0.20
            * (1 / 0.95) ** 0.15
        )
        self.assertAlmostEqual(expected, score)

    def test_composite_score_is_none_when_required_ratio_is_missing(self) -> None:
        self.assertIsNone(
            MODULE.composite_score(
                throughput_ratio=1.0,
                cpu_delivery_ratio=None,
                p99_ratio=1.0,
                rss_ratio=1.0,
            )
        )


if __name__ == "__main__":
    unittest.main()

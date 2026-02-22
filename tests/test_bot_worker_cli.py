import unittest

from proxy_cracker.bot_worker import build_parser


class TestBotWorkerCli(unittest.TestCase):
    def test_concurrency_option(self) -> None:
        args = build_parser().parse_args(["--name", "bot-1", "--concurrency", "8"])
        self.assertEqual(args.concurrency, 8)

    def test_result_batch_options(self) -> None:
        args = build_parser().parse_args(
            [
                "--name",
                "bot-1",
                "--result-batch-size",
                "30",
                "--result-flush-interval",
                "0.25",
            ]
        )
        self.assertEqual(args.result_batch_size, 30)
        self.assertEqual(args.result_flush_interval, 0.25)


if __name__ == "__main__":
    unittest.main()

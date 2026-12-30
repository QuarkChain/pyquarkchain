import unittest
from unittest.mock import patch

from quarkchain.tools import count_total_balance


def header(shard: int, height: int):
    return {
        "chainId": hex(shard),
        "shardId": "0x0",
        "id": "shard%d-height%d" % (shard, height),
    }


class FakeClient:
    """Serves root blocks by height, each one as its list of minor block headers."""

    def __init__(self, root_blocks):
        self.root_blocks = root_blocks
        self.requested = []

    def call(self, method, height):
        assert method == "getRootBlockByHeight"
        self.requested.append(int(height, 16))
        # A repeated request means that the search does not move to older blocks.
        assert len(self.requested) == len(set(self.requested))
        headers = self.root_blocks.get(int(height, 16))
        return headers and {"hash": height, "minorBlockHeaders": headers}


class TestCountTotalBalance(unittest.TestCase):
    def fetch(self, root_blocks, height):
        client = FakeClient(root_blocks)
        with patch.object(count_total_balance, "get_jsonrpc_cli", return_value=client):
            fetcher = count_total_balance.Fetcher("http://localhost", 1)
        rb, ids = fetcher.get_latest_minor_block_id_from_root_block(height)
        return client, rb, ids

    def test_latest_ids_from_several_root_blocks(self):
        root_blocks = {
            10: [header(s, 100 + h) for s in range(4) for h in range(2)],
            9: [header(0, 90), header(4, 90), header(4, 91), header(5, 90)],
            8: [header(5, 80), header(6, 80), header(7, 80), header(7, 81)],
        }
        client, rb, ids = self.fetch(root_blocks, 10)

        self.assertEqual(client.requested, [10, 9, 8])
        self.assertEqual(rb["hash"], hex(10))
        self.assertCountEqual(
            ids,
            ["shard%d-height101" % s for s in range(4)]
            + ["shard4-height91", "shard5-height90"]
            + ["shard6-height80", "shard7-height81"],
        )

    def test_missing_root_block(self):
        with self.assertRaisesRegex(RuntimeError, "root block at height 10"):
            self.fetch({}, 10)

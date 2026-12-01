"""离线交班包导入、受理单签发与续办进度的契约测试。

与 test_api.py 一样直接调用领域路由函数（不经 TestClient），错误用 HTTPException
断言，保持依赖集不变。

覆盖业务要点：
- 导入接口只受理交出节点负责过的区段，越界整体拒收且不落库；
- 重复导入同一文件可回查，同一序号只接纳一次，不同文件的相同序号分别保留；
- 接手节点已确认的进度必须保留，冲突结果不能覆盖；
- 空缺区段与有争议的办结会截断可办区间，不会被连成一段直接跨过去；
- 已划交区段进入接手节点可办范围，未交付区段仍由原班承担补办责任；
- 消费进度从离线交班受理单读取可继续序号，断线合并不遗漏 41。
"""

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from app.offline_handover_feature import (
    ConfirmInput,
    FileInput,
    EntryInput,
    PackageInput,
    ResponsibilityInput,
    confirm_seq,
    consumption_progress,
    get_package,
    get_sequence,
    import_package,
    list_files,
    list_packages,
    node_workable,
    register_responsibility,
)


def make_package(package_code, receiver_node, files):
    return PackageInput(
        package_code=package_code,
        receiver_node=receiver_node,
        files=[
            FileInput(
                file_code=file["file_code"],
                handover_node=file["handover_node"],
                entries=[EntryInput(**entry) for entry in file["entries"]],
            )
            for file in files
        ],
    )


class OfflineHandoverTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(
                os.environ,
                {"OFFLINE_HANDOVER_DB": str(Path(temp) / "offline_handover.db")},
            )
        )
        self.old_node = "H18"
        self.new_node = "H19"

    def grant(self, node, seq_from, seq_to):
        result = register_responsibility(
            ResponsibilityInput(node=node, seq_from=seq_from, seq_to=seq_to)
        )
        self.assertTrue(result["ok"])

    def import_package(self, payload):
        return import_package(make_package(**payload))

    def test_full_h18_handoff_scenario(self):
        # 旧节点负责过 40-49，导入接口据此判定可受理区段。
        self.grant(self.old_node, 40, 49)

        # 接手节点此前在线确认过 42 的另一份结果（与离线包结果不同）。
        confirm_42 = confirm_seq(
            ConfirmInput(
                seq=42, result="在线结果-42", node=self.new_node, source="online-42"
            )
        )
        self.assertTrue(confirm_42["ok"])

        # 旧节点恢复联网，迟到的 40、42、43 三条先到，缺 41。
        first = self.import_package(
            {
                "package_code": "PKG-1",
                "receiver_node": self.new_node,
                "files": [
                    {
                        "file_code": "FILE-A",
                        "handover_node": self.old_node,
                        "entries": [
                            {"seq": 40, "result": "离线结果-40"},
                            {"seq": 42, "result": "离线结果-42"},
                            {"seq": 43, "result": "离线结果-43"},
                        ],
                    }
                ],
            }
        )
        # 受理单已签发，40/42/43 被接纳，41 是空缺。
        self.assertEqual(first["received_sequences"], [40, 42, 43])
        self.assertIn(41, first["gap_sequences"])
        # 42 同时存在离线与在线两份不同结果，构成争议。
        self.assertEqual(first["disputed_sequences"], [42])

        # 空缺与争议不能被连成一段跨过去：可继续序号停在第一个阻断点 41；
        # 此前 40 已干净办结，作为连续办结末序号保留。
        self.assertEqual(first["resumable_seq"], 41)
        self.assertEqual(first["continuous_done_seq"], 40)
        self.assertEqual(first["blocked_at"], 41)

        # 序号 42 能分别查到两份来源。
        seq42 = get_sequence(42)
        self.assertTrue(seq42["disputed"])
        origins = {item["origin"] for item in seq42["sources"]}
        self.assertEqual(origins, {"离线交班包", "接手确认"})
        self.assertEqual(len(seq42["sources"]), 2)
        # 已确认进度保留，仍是在线结果。
        self.assertEqual(seq42["confirmed"]["result"], "在线结果-42")

        # 接班人再次确认 42（相同结果）：幂等且原确认被保留，不新增来源。
        again = confirm_seq(
            ConfirmInput(seq=42, result="在线结果-42", node=self.new_node)
        )
        self.assertTrue(again["preserved"])
        seq42_reloaded = get_sequence(42)
        self.assertEqual(len(seq42_reloaded["sources"]), 2)

        # 试图用离线结果覆盖 42 必须被拒绝，已确认进度不被改写。
        with self.assertRaises(HTTPException) as error:
            confirm_seq(
                ConfirmInput(seq=42, result="离线结果-42", node=self.new_node)
            )
        self.assertEqual(error.exception.status_code, 409)
        self.assertEqual(get_sequence(42)["confirmed"]["result"], "在线结果-42")

        # 随后补传缺的 41（新文件，仍属于同一交班包）。
        second = self.import_package(
            {
                "package_code": "PKG-1",
                "receiver_node": self.new_node,
                "files": [
                    {
                        "file_code": "FILE-B",
                        "handover_node": self.old_node,
                        "entries": [{"seq": 41, "result": "离线结果-41"}],
                    }
                ],
            }
        )
        self.assertEqual(second["newly_accepted_sequences"], [41])
        # 合并后不因断线遗漏 41：40、41 连续干净办结，42 仍是争议阻断点。
        # 受理单只覆盖本包实际交出跨度 40-43，未随包交出的 44-49 不计空缺。
        self.assertEqual(second["gap_sequences"], [])
        self.assertEqual(second["disputed_sequences"], [42])
        self.assertEqual(second["continuous_done_seq"], 41)
        self.assertEqual(second["resumable_seq"], 42)
        self.assertEqual(second["blocked_at"], 42)

        # 重新提交初次文件 FILE-A：全部命中幂等，41 只被接纳过一次。
        resubmit = self.import_package(
            {
                "package_code": "PKG-1",
                "receiver_node": self.new_node,
                "files": [
                    {
                        "file_code": "FILE-A",
                        "handover_node": self.old_node,
                        "entries": [
                            {"seq": 40, "result": "离线结果-40"},
                            {"seq": 42, "result": "离线结果-42"},
                            {"seq": 43, "result": "离线结果-43"},
                        ],
                    }
                ],
            }
        )
        self.assertTrue(resubmit["duplicate"])
        self.assertEqual(resubmit["newly_accepted_sequences"], [])
        self.assertEqual(resubmit["duplicate_sequences"], [40, 42, 43])

        # 查询接口仍能分别查到 42 的两份来源，41 只被接纳一次。
        seq41 = get_sequence(41)
        self.assertEqual(len(seq41["sources"]), 1)
        self.assertEqual(len(seq42_reloaded["sources"]), 2)

        # 已收文件与节点可回查。
        files = list_files(node=self.old_node)["files"]
        self.assertEqual({f["file_code"] for f in files}, {"FILE-A", "FILE-B"})

        # 受理单查询与包清单也可回查。
        self.assertEqual(list_packages()["packages"], ["PKG-1"])
        receipt = get_package("PKG-1")
        self.assertEqual(receipt["resumable_seq"], 42)

    def test_import_rejects_segments_not_owned_by_handover_node(self):
        self.grant(self.old_node, 40, 41)
        # 43 不在旧节点负责过的区段内，整份包拒收。
        with self.assertRaises(HTTPException) as error:
            self.import_package(
                {
                    "package_code": "PKG-X",
                    "receiver_node": self.new_node,
                    "files": [
                        {
                            "file_code": "FILE-X",
                            "handover_node": self.old_node,
                            "entries": [
                                {"seq": 40, "result": "a"},
                                {"seq": 43, "result": "b"},
                            ],
                        }
                    ],
                }
            )
        self.assertEqual(error.exception.status_code, 409)
        self.assertEqual(error.exception.detail["rejected"][0]["seq"], 43)
        # 整体回滚：没有任何文件或受理单落库。
        self.assertEqual(list_packages()["packages"], [])
        self.assertEqual(list_files()["files"], [])

    def test_workable_scope_split_between_receiver_and_original_shift(self):
        # 旧节点负责 40-45，但本次只把 40-43 划交给接手节点。
        self.grant(self.old_node, 40, 45)
        self.grant(self.new_node, 40, 43)
        self.import_package(
            {
                "package_code": "PKG-2",
                "receiver_node": self.new_node,
                "files": [
                    {
                        "file_code": "FILE-C",
                        "handover_node": self.old_node,
                        "entries": [
                            {"seq": 40, "result": "r40"},
                            {"seq": 41, "result": "r41"},
                            {"seq": 43, "result": "r43"},
                        ],
                    }
                ],
            }
        )
        # 旧节点：已交付 40/41/43；42 虽未交付但已划交，归接手续办；
        # 44-45 未交付也未划交，仍是原班补办责任。
        old_workable = node_workable(self.old_node)
        self.assertEqual(old_workable["remedial_ranges"], [[44, 45]])
        self.assertEqual(old_workable["delivered_ranges"], [[40, 41], [43, 43]])

        # 接手节点：已划交范围内仅空缺 42 可续办；已办结项与未划交区段都不进入。
        new_workable = node_workable(self.new_node)
        self.assertEqual(new_workable["receiver_ranges"], [[42, 42]])

    def test_consumption_progress_reads_receipt_resumable_seq(self):
        self.grant(self.old_node, 40, 43)
        self.import_package(
            {
                "package_code": "PKG-3",
                "receiver_node": self.new_node,
                "files": [
                    {
                        "file_code": "FILE-D",
                        "handover_node": self.old_node,
                        "entries": [
                            {"seq": 40, "result": "r40"},
                            {"seq": 41, "result": "r41"},
                        ],
                    }
                ],
            }
        )
        progress = consumption_progress(self.new_node)
        receipt = progress["receipts"][0]
        # 受理单登记的可继续序号即消费进度读取的续办点。
        self.assertEqual(receipt["resumable_seq"], 42)
        self.assertEqual(receipt["continuous_done_seq"], 41)
        # 本包实际交出跨度止于 41，跨度内没有空缺；42、43 未随包交出，不记空缺。
        self.assertEqual(receipt["gap_sequences"], [])

    def test_same_sequence_from_two_files_kept_as_separate_sources(self):
        self.grant(self.old_node, 40, 42)
        self.import_package(
            {
                "package_code": "PKG-4",
                "receiver_node": self.new_node,
                "files": [
                    {
                        "file_code": "F1",
                        "handover_node": self.old_node,
                        "entries": [{"seq": 42, "result": "版本一"}],
                    },
                    {
                        "file_code": "F2",
                        "handover_node": self.old_node,
                        "entries": [{"seq": 42, "result": "版本二"}],
                    },
                ],
            }
        )
        seq42 = get_sequence(42)
        self.assertEqual(len(seq42["sources"]), 2)
        self.assertTrue(seq42["disputed"])
        # 两份来源分别挂在各自文件下，可独立回查。
        self.assertEqual({item["file_code"] for item in seq42["sources"]}, {"F1", "F2"})

    def test_file_cannot_be_attached_to_two_different_packages(self):
        self.grant(self.old_node, 40, 41)
        self.import_package(
            {
                "package_code": "PKG-5",
                "receiver_node": self.new_node,
                "files": [
                    {
                        "file_code": "SHARED",
                        "handover_node": self.old_node,
                        "entries": [{"seq": 40, "result": "a"}],
                    }
                ],
            }
        )
        with self.assertRaises(HTTPException) as error:
            self.import_package(
                {
                    "package_code": "PKG-6",
                    "receiver_node": self.new_node,
                    "files": [
                        {
                            "file_code": "SHARED",
                            "handover_node": self.old_node,
                            "entries": [{"seq": 40, "result": "a"}],
                        }
                    ],
                }
            )
        self.assertEqual(error.exception.status_code, 409)


if __name__ == "__main__":
    unittest.main()

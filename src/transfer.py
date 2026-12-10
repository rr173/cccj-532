# -*- coding: utf-8 -*-
"""跨仓调拨子系统的独立导入入口。

实现位于 :mod:`archival`（与既有 ArchiveManager 同一个管理器模块），
本模块只做重新导出，方便 ``from transfer import TransferManager`` 之类
的调用习惯。
"""
from archival import (  # noqa: F401
    DualInventorySnapshot,
    DualReadTransaction,
    OrderConflictError,
    TransferError,
    TransferManager,
    TransferRequest,
    TransferResult,
    TransferRecoveryError,
    TransferValidationError,
    UnknownSkuError,
    UnknownWarehouseError,
    Warehouse,
    InsufficientStockError,
    cross_warehouse_transfer,
    open_dual_snapshot,
    transfer_between,
)

__all__ = [
    "TransferManager",
    "Warehouse",
    "TransferRequest",
    "TransferResult",
    "DualInventorySnapshot",
    "DualReadTransaction",
    "TransferError",
    "TransferValidationError",
    "UnknownWarehouseError",
    "UnknownSkuError",
    "InsufficientStockError",
    "OrderConflictError",
    "TransferRecoveryError",
    "transfer_between",
    "open_dual_snapshot",
    "cross_warehouse_transfer",
]

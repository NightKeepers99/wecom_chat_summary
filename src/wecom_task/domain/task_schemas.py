"""11 种 messagetask 任务类型的 Pydantic v2 强约束 Schema 与注册表。"""

from dataclasses import dataclass
from enum import Enum
from typing import Dict, List, Literal, Optional, Tuple, Type

from pydantic import BaseModel, ConfigDict, Field


TASK_ID_OFFSET = 1_000_000_000
INT32_MAX = 2_147_483_647


def build_task_id(root_message_id: int) -> int:
    """使用 10 亿固定偏移生成 Int32 安全且幂等的任务 ID。"""
    if root_message_id <= 0:
        raise ValueError(f"root_message_id must be positive, got {root_message_id}")
    task_id = TASK_ID_OFFSET + int(root_message_id)
    if task_id > INT32_MAX:
        raise ValueError(f"Generated task_id {task_id} exceeds Int32 max {INT32_MAX}")
    return task_id


class TaskTypeEnum(str, Enum):
    REFUND_AUDIT = "REFUND_AUDIT"
    PRODUCT_SOLD_OUT = "PRODUCT_SOLD_OUT"
    STORE_BUSINESS_STATUS = "STORE_BUSINESS_STATUS"
    BIG_ORDER_MONITOR = "BIG_ORDER_MONITOR"
    FAILED_ORDER_MONITOR = "FAILED_ORDER_MONITOR"
    QUERY_INFO = "QUERY_INFO"
    MODIFY_BUSINESS_TIME = "MODIFY_BUSINESS_TIME"
    ACCOUNT_RESET_OR_QUERY = "ACCOUNT_RESET_OR_QUERY"
    CLAIM_APPLY_REGISTER = "CLAIM_APPLY_REGISTER"
    CANCEL_ORDER = "CANCEL_ORDER"
    SYSTEM_CONSULT = "SYSTEM_CONSULT"


class TaskClassificationOutput(BaseModel):
    """Step 2 LLM 分类、有效性与完结状态强约束输出。"""

    model_config = ConfigDict(extra="forbid")

    is_valid_task: bool = Field(
        description="是否为有效业务任务。闲聊、寒暄、群公告通知、纯无上下文孤立图片为 false。"
    )
    task_type: Optional[TaskTypeEnum] = Field(
        default=None,
        description="is_valid_task 为 true 时必填，必须是 11 种枚举值之一；否则为 null。",
    )
    task_status: Literal[10, 20, 30] = Field(
        description="10=进行中(未明确完结), 20=已完成(客服已明确操作/处理/退单/解决), 30=无效/非业务任务。"
    )
    complete_message_id: Optional[int] = Field(
        default=None,
        description="当 task_status=20 时，填写确认完结的那条客服消息的 messageId；否则为 null。",
    )
    reason: str = Field(default="", description="简短判定理由（仅调试用，不入库）。")


class _StrictTaskInfoBase(BaseModel):
    model_config = ConfigDict(extra="forbid")


class RefundAuditInfo(_StrictTaskInfoBase):
    storeName: str = Field(default="", description="门店名称（必填）")
    storeMappingCode: str = Field(default="", description="门店映射码（可空）")
    fromType: str = Field(default="", description="订单渠道，如美团/饿了么/淘宝闪购/微信小程序（必填）")
    sn: str = Field(default="", description="订单流水号（可空）")
    refundType: str = Field(default="", description="退款类型（可空）")
    refundReason: str = Field(default="", description="退款原因（可空）")


class ProductSoldOutInfo(_StrictTaskInfoBase):
    storeName: str = Field(default="", description="门店名称（必填）")
    storeMappingCode: str = Field(default="", description="门店映射码（可空）")
    DO: str = Field(default="", description="DO（可空）")
    DM: str = Field(default="", description="DM（可空）")
    fromType: str = Field(default="", description="操作渠道，如所有渠道/美团/淘宝闪购/小程序（必填）")
    type: Literal["上架", "下架", "长期下架", "售罄", "售卖", ""] = Field(
        default="", description="操作类型：上架/下架/长期下架/售罄/售卖（必填）"
    )
    products: List[str] = Field(default_factory=list, description="餐品名称列表（必填）")
    productSpecials: List[str] = Field(default_factory=list, description="特殊要求列表（可空）")
    reason: str = Field(default="", description="操作原因（默认可空，仅永和大王不可为空）")
    operateTime: str = Field(default="", description="操作时间，未指定具体时间但要求立即执行可填'立即'（必填）")
    restoreTime: str = Field(default="", description="恢复时间（可空）")


class StoreBusinessStatusInfo(_StrictTaskInfoBase):
    storeName: str = Field(default="", description="门店名称（必填）")
    storeMappingCode: str = Field(default="", description="门店映射码（可空）")
    TDO: str = Field(default="", description="TDO（可空）")
    TDM: str = Field(default="", description="TDM（可空）")
    fromType: str = Field(default="", description="操作渠道（必填）")
    type: Literal["营业", "休息", ""] = Field(default="", description="操作类型：营业/休息（必填）")
    reason: str = Field(default="", description="操作原因（默认可空，仅永和大王不可为空）")
    operateTime: str = Field(default="", description="操作时间（必填）")
    restoreTime: str = Field(default="", description="恢复时间（可空）")


class BigOrderMonitorInfo(_StrictTaskInfoBase):
    fromType: str = Field(default="", description="订单渠道（必填）")
    sn: str = Field(default="", description="订单流水号（可空）")
    businessType: str = Field(default="", description="业务类型（可空）")
    orderTime: str = Field(default="", description="下单时间（可空）")
    expectDeliveryTime: str = Field(default="", description="预计送达时间（可空）")
    storeName: str = Field(default="", description="门店名称（必填）")
    storeMappingCode: str = Field(default="", description="门店映射码（可空）")


class FailedOrderMonitorInfo(_StrictTaskInfoBase):
    storeName: str = Field(default="", description="门店名称（必填）")
    storeMappingCode: str = Field(default="", description="门店映射码（可空）")
    fromType: str = Field(default="", description="订单渠道（必填）")
    orderNo: str = Field(default="", description="订单号（可空）")
    sn: str = Field(default="", description="订单流水号（可空）")


class QueryInfo(_StrictTaskInfoBase):
    storeName: str = Field(default="", description="门店名称（必填）")
    storeMappingCode: str = Field(default="", description="门店映射码（必填）")
    fromType: str = Field(default="", description="订单渠道（必填）")
    orderNo: str = Field(default="", description="订单号（可空）")
    sn: str = Field(default="", description="订单流水号（可空）")
    queryContent: str = Field(default="", description="查询内容（必填）")


class ModifyBusinessTimeInfo(_StrictTaskInfoBase):
    storeName: str = Field(default="", description="门店名称（必填）")
    storeMappingCode: str = Field(default="", description="门店映射码（可空）")
    TDO: str = Field(default="", description="TDO（可空）")
    TDM: str = Field(default="", description="TDM（可空）")
    fromType: str = Field(default="", description="操作渠道（必填）")
    operateTime: str = Field(default="", description="操作时间（可空）")
    businessTime: str = Field(default="", description="更改后的营业时间（必填）")


class AccountResetOrQueryInfo(_StrictTaskInfoBase):
    systemName: str = Field(default="", description="系统名称，如 BOMS/H5 等（必填）")
    merchantId: str = Field(default="", description="运营商编号（必填）")
    account: str = Field(default="", description="账号（可空）")
    pwd: str = Field(default="", description="密码（可空）")


class ClaimApplyRegisterInfo(_StrictTaskInfoBase):
    storeName: str = Field(default="", description="门店名称（必填）")
    storeMappingCode: str = Field(default="", description="门店映射码（必填）")
    fromType: str = Field(default="", description="订单渠道（必填）")
    orderNo: str = Field(default="", description="订单号（可空）")
    sn: str = Field(default="", description="订单流水号（可空）")
    reason: str = Field(default="", description="索赔原因（必填）")


class CancelOrderInfo(_StrictTaskInfoBase):
    storeName: str = Field(default="", description="门店名称（必填）")
    storeMappingCode: str = Field(default="", description="门店映射码（必填）")
    fromType: str = Field(default="", description="订单渠道（必填）")
    orderNo: str = Field(default="", description="订单号（可空）")
    sn: str = Field(default="", description="订单流水号（可空）")
    result: Literal["同意", "不同意", ""] = Field(default="", description="取消结果：同意/不同意（可空）")


class SystemConsultInfo(_StrictTaskInfoBase):
    categories: str = Field(
        default="",
        description=(
            "建议分类（必填；优先匹配配置变更需求/配送问题/订单相关问题/商品/菜单管理/"
            "权限/账号管理/费用/结算问题/渠道对接/开通/门店绑定/配置/接口对接/技术问题/"
            "系统故障或BUG/咨询/查询）"
        ),
    )
    summaryContent: str = Field(
        default="", description="任务总结（必填；仅写简洁真实的业务事实，不写推理或未证实原因）"
    )


@dataclass(frozen=True)
class TaskTypeSpec:
    task_type: TaskTypeEnum
    label: str
    boundary: str
    model_cls: Type[BaseModel]
    required_fields: Tuple[str, ...]


TASK_TYPE_REGISTRY: Dict[TaskTypeEnum, TaskTypeSpec] = {
    TaskTypeEnum.REFUND_AUDIT: TaskTypeSpec(
        task_type=TaskTypeEnum.REFUND_AUDIT,
        label="退款审核",
        boundary="明确申请退款/退单（含门店因售罄申请退款）；区别于仅询问是否同意取消订单(CANCEL_ORDER)和单纯上下架(PRODUCT_SOLD_OUT)。",
        model_cls=RefundAuditInfo,
        required_fields=("storeName", "fromType"),
    ),
    TaskTypeEnum.PRODUCT_SOLD_OUT: TaskTypeSpec(
        task_type=TaskTypeEnum.PRODUCT_SOLD_OUT,
        label="餐品售罄售卖",
        boundary="单纯要求上架/下架/长期下架/置售罄/恢复售卖餐品，且不涉及退款；若明确要求退单则归 REFUND_AUDIT。",
        model_cls=ProductSoldOutInfo,
        required_fields=("storeName", "fromType", "type", "products", "operateTime"),
    ),
    TaskTypeEnum.STORE_BUSINESS_STATUS: TaskTypeSpec(
        task_type=TaskTypeEnum.STORE_BUSINESS_STATUS,
        label="门店营业状态",
        boundary="门店临时设置营业或休息/置休/闭店；修改固定营业时间段归 MODIFY_BUSINESS_TIME。",
        model_cls=StoreBusinessStatusInfo,
        required_fields=("storeName", "fromType", "type", "operateTime"),
    ),
    TaskTypeEnum.BIG_ORDER_MONITOR: TaskTypeSpec(
        task_type=TaskTypeEnum.BIG_ORDER_MONITOR,
        label="大单监控",
        boundary="大额订单提醒、监控、核实出餐或预计送达时间。",
        model_cls=BigOrderMonitorInfo,
        required_fields=("fromType", "storeName"),
    ),
    TaskTypeEnum.FAILED_ORDER_MONITOR: TaskTypeSpec(
        task_type=TaskTypeEnum.FAILED_ORDER_MONITOR,
        label="失败单监控",
        boundary="推单失败、落单失败、异常失败单监控与跟进。",
        model_cls=FailedOrderMonitorInfo,
        required_fields=("storeName", "fromType"),
    ),
    TaskTypeEnum.QUERY_INFO: TaskTypeSpec(
        task_type=TaskTypeEnum.QUERY_INFO,
        label="查询信息",
        boundary="查询具体订单、配送、账单或门店业务信息。",
        model_cls=QueryInfo,
        required_fields=("storeName", "storeMappingCode", "fromType", "queryContent"),
    ),
    TaskTypeEnum.MODIFY_BUSINESS_TIME: TaskTypeSpec(
        task_type=TaskTypeEnum.MODIFY_BUSINESS_TIME,
        label="修改营业时间",
        boundary="调整门店营业时间段（如延长/缩短营业时间）。",
        model_cls=ModifyBusinessTimeInfo,
        required_fields=("storeName", "fromType", "businessTime"),
    ),
    TaskTypeEnum.ACCOUNT_RESET_OR_QUERY: TaskTypeSpec(
        task_type=TaskTypeEnum.ACCOUNT_RESET_OR_QUERY,
        label="账号密码重置/查询",
        boundary="BOMS/H5 等系统账号密码重置、解锁或查询。",
        model_cls=AccountResetOrQueryInfo,
        required_fields=("systemName", "merchantId"),
    ),
    TaskTypeEnum.CLAIM_APPLY_REGISTER: TaskTypeSpec(
        task_type=TaskTypeEnum.CLAIM_APPLY_REGISTER,
        label="索赔申请及登记",
        boundary="餐损、骑手原因或平台索赔的申请与登记。",
        model_cls=ClaimApplyRegisterInfo,
        required_fields=("storeName", "storeMappingCode", "fromType", "reason"),
    ),
    TaskTypeEnum.CANCEL_ORDER: TaskTypeSpec(
        task_type=TaskTypeEnum.CANCEL_ORDER,
        label="取消订单",
        boundary="客服或门店询问/确认是否同意取消订单（如‘客人不想要了，请问是否同意取消’）。",
        model_cls=CancelOrderInfo,
        required_fields=("storeName", "storeMappingCode", "fromType"),
    ),
    TaskTypeEnum.SYSTEM_CONSULT: TaskTypeSpec(
        task_type=TaskTypeEnum.SYSTEM_CONSULT,
        label="系统客服咨询",
        boundary="系统操作咨询、售罄后仍可下单等异常排查、平台规则询问，以及明确属业务咨询但不属前 10 类的兜底类型。",
        model_cls=SystemConsultInfo,
        required_fields=("categories", "summaryContent"),
    ),
}


def compute_task_info_collected(
    task_type: TaskTypeEnum,
    info_model: BaseModel,
    brand_name: str = "",
) -> bool:
    """根据 message任务类型.xlsx 的 N/Y 规则确定性计算 taskInfoCollected。"""
    spec = TASK_TYPE_REGISTRY[task_type]
    required = list(spec.required_fields)
    if (
        brand_name == "永和大王"
        and task_type
        in {TaskTypeEnum.PRODUCT_SOLD_OUT, TaskTypeEnum.STORE_BUSINESS_STATUS}
        and "reason" not in required
    ):
        required.append("reason")

    data = info_model.model_dump()
    for field_name in required:
        value = data.get(field_name)
        if isinstance(value, str):
            if not value.strip():
                return False
        elif isinstance(value, list):
            if not value or not any(str(item).strip() for item in value):
                return False
        elif value is None:
            return False
    return True

import json
import time

from fastapi import APIRouter, Depends
from pydantic import BaseModel
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from src.platform.ai.ai_client import AIClient, normalize_openai_base_url
from src.platform.persistence.database import get_db
from src.platform.persistence.models import AIModel, AIService, AppSettings
from src.web.errors import ai_api_error, api_error

# 删除模型时须级联清理的 AppSettings 模型引用键，避免残留悬空 ID 反复告警。
_MODEL_REF_SETTING_KEYS = (
    "news_analysis_model_id",
    "assistant_compression_model_id",
)


def _clear_deleted_model_references(db: Session, deleted_ids: set[int]) -> None:
    if not deleted_ids:
        return
    str_ids = {str(mid) for mid in deleted_ids}
    rows = (
        db.query(AppSettings)
        .filter(AppSettings.key.in_(_MODEL_REF_SETTING_KEYS))
        .all()
    )
    cleared_news = False
    for row in rows:
        if str(row.value or "").strip() in str_ids:
            row.value = ""
            if row.key == "news_analysis_model_id":
                cleared_news = True
    if cleared_news:
        try:
            from src.modules.market.news_flow_scheduler import invalidate_analysis_client_cache

            invalidate_analysis_client_cache()
        except Exception:
            pass
    try:
        from src.platform.ai.ai_failover import clear_ai_failover_state

        clear_ai_failover_state()
    except Exception:
        pass

router = APIRouter()


def _infer_capabilities(model_id: str) -> list[str]:
    """按模型 id 关键字推断能力标签。

    候选值:
    - "chat": 默认,所有模型都有
    - "quick": 轻量/便宜/快,适合盘中监测、新闻分析等高频场景
    - "deep": 强推理,适合 tradingagents 多空辩论等重场景
    - "vision": 多模态,可看图
    """
    lower = (model_id or "").lower()
    caps: list[str] = ["chat"]
    if any(k in lower for k in ("vision", "vl", "multimodal", "omni")):
        caps.append("vision")
    if any(k in lower for k in ("flash", "mini", "fast", "lite", "light", "turbo", "small")):
        caps.append("quick")
    deep = (
        lower.startswith(("o1", "o3", "o4"))
        or lower.startswith(("glm-4.5", "glm-4.6", "glm-5"))
        or "deepseek-reasoner" in lower
        or "qwen3" in lower
        or "gemini-2.5" in lower
    )
    if deep:
        caps.append("deep")
    return caps


def _parse_caps(raw: str | None) -> list[str]:
    if not raw:
        return []
    try:
        data = json.loads(raw)
        return [c for c in data if isinstance(c, str)] if isinstance(data, list) else []
    except Exception:
        return []


# --- Service ---


class ServiceCreate(BaseModel):
    name: str
    base_url: str
    api_key: str = ""


class ServiceUpdate(BaseModel):
    name: str | None = None
    base_url: str | None = None
    api_key: str | None = None


class ModelResponse(BaseModel):
    id: int
    name: str
    service_id: int
    model: str
    is_default: bool
    capabilities: list[str] = []

    class Config:
        from_attributes = True


class ServiceResponse(BaseModel):
    id: int
    name: str
    base_url: str
    api_key: str
    models: list[ModelResponse] = []

    class Config:
        from_attributes = True


@router.get("/services", response_model=list[ServiceResponse])
def list_services(db: Session = Depends(get_db)):
    services = db.query(AIService).order_by(AIService.id).all()
    return [_service_to_response(s) for s in services]


def _service_to_response(service: AIService) -> dict:
    return {
        "id": service.id,
        "name": service.name,
        "base_url": service.base_url,
        "api_key": service.api_key or "",
        "models": [
            {
                "id": m.id,
                "name": m.name,
                "service_id": m.service_id,
                "model": m.model,
                "is_default": m.is_default,
                "capabilities": _parse_caps(m.capabilities) or _infer_capabilities(m.model),
            }
            for m in service.models
        ],
    }


@router.post("/services", response_model=ServiceResponse)
def create_service(body: ServiceCreate, db: Session = Depends(get_db)):
    data = body.model_dump()
    data["name"] = (data.get("name") or "").strip()
    data["base_url"] = normalize_openai_base_url(data.get("base_url") or "")
    data["api_key"] = (data.get("api_key") or "").strip()
    service = AIService(**data)
    db.add(service)
    db.commit()
    db.refresh(service)
    return _service_to_response(service)


@router.put("/services/{service_id}", response_model=ServiceResponse)
def update_service(service_id: int, body: ServiceUpdate, db: Session = Depends(get_db)):
    service = db.query(AIService).filter(AIService.id == service_id).first()
    if not service:
        raise api_error(404, "ai_service_not_found", "AI 服务商不存在")

    data = body.model_dump(exclude_unset=True)
    if "name" in data and data["name"] is not None:
        data["name"] = data["name"].strip()
    if "base_url" in data and data["base_url"] is not None:
        data["base_url"] = normalize_openai_base_url(data["base_url"])
    if "api_key" in data and data["api_key"] is not None:
        data["api_key"] = data["api_key"].strip()

    for key, value in data.items():
        setattr(service, key, value)

    db.commit()
    db.refresh(service)
    from src.platform.ai.ai_failover import clear_ai_failover_state
    from src.modules.market.news_analysis import reset_analysis_breaker
    clear_ai_failover_state()
    reset_analysis_breaker()
    return _service_to_response(service)


@router.delete("/services/{service_id}")
def delete_service(service_id: int, db: Session = Depends(get_db)):
    service = db.query(AIService).filter(AIService.id == service_id).first()
    if not service:
        raise api_error(404, "ai_service_not_found", "AI 服务商不存在")
    child_ids = {
        int(mid)
        for (mid,) in db.query(AIModel.id).filter(AIModel.service_id == service_id).all()
    }
    db.delete(service)
    _clear_deleted_model_references(db, child_ids)
    db.commit()
    return {"ok": True}


# --- Model ---


class ModelCreate(BaseModel):
    name: str = ""
    service_id: int
    model: str
    is_default: bool = False


class ModelUpdate(BaseModel):
    name: str | None = None
    service_id: int | None = None
    model: str | None = None
    is_default: bool | None = None


class BatchModelItem(BaseModel):
    name: str = ""
    model: str
    is_default: bool = False


class BatchModelCreate(BaseModel):
    models: list[BatchModelItem] = []


@router.get("/models", response_model=list[ModelResponse])
def list_models(db: Session = Depends(get_db)):
    return db.query(AIModel).order_by(AIModel.id).all()


@router.post("/models", response_model=ModelResponse)
def create_model(body: ModelCreate, db: Session = Depends(get_db)):
    service = db.query(AIService).filter(AIService.id == body.service_id).first()
    if not service:
        raise api_error(400, "ai_service_not_found", "AI 服务商不存在")

    if body.is_default:
        db.query(AIModel).update({"is_default": False})

    data = body.model_dump()
    if not data["name"]:
        data["name"] = data["model"]
    model = AIModel(**data)
    db.add(model)
    db.commit()
    db.refresh(model)
    return model


@router.put("/models/{model_id}", response_model=ModelResponse)
def update_model(model_id: int, body: ModelUpdate, db: Session = Depends(get_db)):
    model = db.query(AIModel).filter(AIModel.id == model_id).first()
    if not model:
        raise api_error(404, "ai_model_not_found", "AI 模型不存在")

    data = body.model_dump(exclude_unset=True)
    if data.get("is_default"):
        db.query(AIModel).update({"is_default": False})

    for key, value in data.items():
        setattr(model, key, value)

    db.commit()
    db.refresh(model)
    from src.platform.ai.ai_failover import clear_ai_failover_state
    from src.modules.market.news_analysis import reset_analysis_breaker
    clear_ai_failover_state()
    reset_analysis_breaker()
    return model


@router.delete("/models/{model_id}")
def delete_model(model_id: int, db: Session = Depends(get_db)):
    model = db.query(AIModel).filter(AIModel.id == model_id).first()
    if not model:
        raise api_error(404, "ai_model_not_found", "AI 模型不存在")
    db.delete(model)
    _clear_deleted_model_references(db, {int(model_id)})
    db.commit()
    return {"ok": True}


@router.post("/models/{model_id}/test")
async def test_model(model_id: int, db: Session = Depends(get_db)):
    from src.modules.administration.onboarding import model_fingerprint, record_check
    model = db.query(AIModel).filter(AIModel.id == model_id).first()
    if not model:
        raise api_error(404, "ai_model_not_found", "AI 模型不存在")

    service = db.query(AIService).filter(AIService.id == model.service_id).first()
    if not service:
        raise api_error(400, "ai_model_service_not_found", "关联的服务商不存在")

    identity = model_fingerprint(model, service)

    try:
        client = AIClient(
            base_url=service.base_url,
            api_key=service.api_key,
            model=model.model,
            scene="model_test",
        )
        # 测试连通性时不下发 temperature:部分模型(如 o1/claude-opus 等)不接受该参数,
        # 省略后对所有模型都安全,避免因 temperature 报错而误判模型不可用。
        reply = await client.chat(
            system_prompt="You are a helpful assistant.",
            user_content="Say 'OK' in one word.",
            temperature=None,
        )
        if not reply.strip():
            raise ValueError("Empty model test response")
        record_check(db, "model", model.id, identity, True)
        from src.platform.ai.ai_failover import clear_ai_failover_state
        from src.modules.market.news_analysis import reset_analysis_breaker
        clear_ai_failover_state()
        reset_analysis_breaker()
        return {"ok": True, "reply": reply.strip()}
    except Exception as exc:
        record_check(db, "model", model.id, identity, False)
        raise ai_api_error(exc, status_code=400) from exc


@router.post("/services/{service_id}/discover-models")
async def discover_models(service_id: int, db: Session = Depends(get_db)):
    service = db.query(AIService).filter(AIService.id == service_id).first()
    if not service:
        raise api_error(404, "ai_service_not_found", "AI 服务商不存在")
    try:
        client = AIClient(base_url=service.base_url, api_key=service.api_key)
        models = await client.list_models()
        return {"models": models}
    except Exception as exc:
        raise ai_api_error(exc, status_code=400) from exc


class SyncModelsResponse(BaseModel):
    fetched: int
    added: int
    skipped: int  # 已存在
    inferred_caps_count: int  # 本次新入库模型里至少有一个推断出 deep/quick/vision 以外额外标签的数量
    models: list[dict]  # 新增的模型详情


@router.post("/services/{service_id}/models/sync")
async def sync_models(service_id: int, db: Session = Depends(get_db)):
    """一键同步服务商侧 /v1/models 到本地 ai_models 表。

    - 拉取远端全部模型 id
    - 对比 ai_models 已有条目,只做增量插入,已存在的保留 is_default 和用户手改 name/capabilities
    - 新增模型按 _infer_capabilities 自动打标签,避免后续路由层无候选
    - 不删除远端已下线但本地仍在的模型(风险大,留给人工)
    """
    service = db.query(AIService).filter(AIService.id == service_id).first()
    if not service:
        raise api_error(404, "ai_service_not_found", "AI 服务商不存在")

    try:
        client = AIClient(base_url=service.base_url, api_key=service.api_key)
        remote_ids = await client.list_models()
    except Exception as exc:
        raise ai_api_error(exc, status_code=400) from exc

    existing = {m.model: m for m in service.models}
    added: list[dict] = []
    skipped = 0
    inferred_extra = 0

    for mid in remote_ids:
        if not mid or mid in existing:
            if mid in existing:
                skipped += 1
            continue
        caps = _infer_capabilities(mid)
        has_extra = any(c in caps for c in ("deep", "quick", "vision"))
        row = AIModel(
            name=mid,
            service_id=service.id,
            model=mid,
            is_default=False,
            capabilities=json.dumps(caps, ensure_ascii=False),
        )
        db.add(row)
        added.append({"model": mid, "capabilities": caps})
        if has_extra:
            inferred_extra += 1

    db.commit()

    return {
        "fetched": len(remote_ids),
        "added": len(added),
        "skipped": skipped,
        "inferred_caps_count": inferred_extra,
        "models": added,
    }


def _batch_add_models_once(service_id: int, body: BatchModelCreate, db: Session):
    service = db.query(AIService).filter(AIService.id == service_id).first()
    if not service:
        raise api_error(404, "ai_service_not_found", "AI 服务商不存在")

    existing = {m.model for m in service.models}
    added = 0
    for item in body.models:
        if not item.model or item.model in existing:
            continue
        if item.is_default:
            db.query(AIModel).update({"is_default": False})
        db.add(
            AIModel(
                name=item.name or item.model,
                service_id=service_id,
                model=item.model,
                is_default=item.is_default,
            )
        )
        existing.add(item.model)
        added += 1
    db.commit()
    return {"added": added}


@router.post("/services/{service_id}/models/batch")
def batch_add_models(
    service_id: int, body: BatchModelCreate, db: Session = Depends(get_db)
):
    """批量写入模型；本地 SQLite 短暂争用时重试并快速返回可读错误。"""
    for attempt in range(3):
        try:
            return _batch_add_models_once(service_id, body, db)
        except OperationalError as exc:
            db.rollback()
            message = str(exc).lower()
            locked = (
                "database is locked" in message or "database table is locked" in message
            )
            if not locked or attempt == 2:
                if locked:
                    raise api_error(409, "database_busy", "数据库正忙，请稍后重试。") from exc
                raise
            time.sleep(0.05 * (attempt + 1))

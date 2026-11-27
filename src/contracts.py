from .models import CdcEvent, CdcOperation


class ContractViolationError(Exception):
    """Raised when an incoming CDC mutation violates the collection data contract."""


class DataContractValidator:
    """Enforces schema contracts and prevents malformed records from reaching vector indexes."""

    def __init__(self) -> None:
        self._required_text_fields: dict[str, list[str]] = {
            "policies": ["title", "body"],
            "contracts": ["contract_name", "clauses"],
            "tickets": ["subject", "description"],
        }

    def validate(self, event: CdcEvent) -> str:
        """Validates event payload and returns canonical text to embed/index."""
        if event.operation in (CdcOperation.DELETE, CdcOperation.ACL_SYNC):
            return ""

        if not event.payload:
            raise ContractViolationError(
                f"Operation {event.operation.value} requires a non-empty payload"
            )

        required = self._required_text_fields.get(event.collection)
        if required:
            missing = [f for f in required if not str(event.payload.get(f, "")).strip()]
            if missing:
                raise ContractViolationError(
                    f"Collection '{event.collection}' missing required fields: {', '.join(missing)}"
                )
            return "\n".join(str(event.payload[f]).strip() for f in required)

        text_parts = [
            f"{k}: {v}"
            for k, v in event.payload.items()
            if isinstance(v, (str, int, float, bool)) and str(v).strip()
        ]
        if not text_parts:
            raise ContractViolationError("Payload contains no indexable scalar text fields")
        return "\n".join(text_parts)

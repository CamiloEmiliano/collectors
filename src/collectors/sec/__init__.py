"""SEC EDGAR public-ingress collector, canonical registry, and lossless emitter (ADR-00004)."""

from __future__ import annotations

from collectors.sec.canon import (
    SEC_EXHIBIT_CANON,
    SEC_FORM_CANON,
    SEC_ITEM_DESCRIPTIONS,
    SEC_SECTION_CANON,
    SECExhibitSpec,
    SECForm8KItem,
    SECFormCategory,
    SECFormSpec,
    SECFormType,
    SECSectionSpec,
    get_form_spec,
    get_forms_by_category,
    get_section_patterns,
    normalize_8k_item_code,
    normalize_form_type,
)

__all__ = [
    "SECExhibitSpec",
    "SECForm8KItem",
    "SECFormCategory",
    "SECFormSpec",
    "SECFormType",
    "SECSectionSpec",
    "SEC_EXHIBIT_CANON",
    "SEC_FORM_CANON",
    "SEC_ITEM_DESCRIPTIONS",
    "SEC_SECTION_CANON",
    "get_form_spec",
    "get_forms_by_category",
    "get_section_patterns",
    "normalize_8k_item_code",
    "normalize_form_type",
]

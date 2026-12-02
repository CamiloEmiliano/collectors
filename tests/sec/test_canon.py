"""Unit tests for Stage 4a universal SEC regulatory canon (ADR-00004)."""

from __future__ import annotations

from pathlib import Path

from collectors.sec import (
    SEC_EXHIBIT_CANON,
    SEC_FORM_CANON,
    SEC_ITEM_DESCRIPTIONS,
    SEC_SECTION_CANON,
    SECForm8KItem,
    SECFormCategory,
    SECFormType,
    get_form_spec,
    get_forms_by_category,
    get_section_patterns,
    normalize_8k_item_code,
    normalize_form_type,
)


def test_canon_cardinality_and_completeness() -> None:
    assert len(SECFormType) == 33
    assert len(SEC_FORM_CANON) == 33
    assert set(SEC_FORM_CANON.keys()) == set(SECFormType)
    assert len(SECFormCategory) == 9
    assert len(SEC_EXHIBIT_CANON) == 9
    assert len(SECForm8KItem) == 32
    assert set(SEC_ITEM_DESCRIPTIONS.keys()) == {item.value for item in SECForm8KItem}
    assert len(SEC_SECTION_CANON) == 39


def test_normalize_form_type_and_lookup() -> None:
    assert normalize_form_type("SEC Form 10k") == "10-K"
    assert normalize_form_type("form 8k/a") == "8-K/A"
    assert normalize_form_type("25-NSE") == "25"
    assert normalize_form_type("10-12B/A") == "10"
    assert normalize_form_type("SC 14D9") == "SC 14D-9"
    assert normalize_form_type("NT10-K/A") == "NT 10-K"
    assert normalize_form_type(None, default="UNKNOWN") == "UNKNOWN"

    spec = get_form_spec("sec form 20f")
    assert spec is not None
    assert spec.form_type == SECFormType.FORM_20F
    assert spec.category == SECFormCategory.FOREIGN_COUNTERPARTY
    assert "Exhibit 8" in spec.tracked_exhibits

    assert get_form_spec("NONEXISTENT-99") is None


def test_category_queries_and_section_patterns() -> None:
    foreign_forms = get_forms_by_category(SECFormCategory.FOREIGN_COUNTERPARTY)
    assert set(foreign_forms) == {
        SECFormType.FORM_20F,
        SECFormType.FORM_20FA,
        SECFormType.FORM_40F,
        SECFormType.FORM_6K,
    }

    all_patterns = get_section_patterns()
    assert len(all_patterns) == 39

    patterns_10k = get_section_patterns("10-K")
    names_10k = {name for name, _ in patterns_10k}
    assert "Item 1 - Business" in names_10k
    assert "Item 1A - Risk Factors" in names_10k
    assert "Item 1C - Cybersecurity" in names_10k
    assert "Item 3.D - Risk Factors (20-F)" not in names_10k

    patterns_20f = get_section_patterns(SECFormType.FORM_20F)
    names_20f = {name for name, _ in patterns_20f}
    assert "Item 3.D - Risk Factors (20-F)" in names_20f
    assert "Item 1 - Business" not in names_20f


def test_normalize_8k_item_code() -> None:
    assert normalize_8k_item_code("8.01") == "Item 8.01"
    assert normalize_8k_item_code("ITEM 1.05 - Cyber") == "Item 1.05"
    assert normalize_8k_item_code("Item 9.99") is None
    assert normalize_8k_item_code("no item here") is None


def test_canon_contains_zero_downstream_graph_or_llm_concepts() -> None:
    canon_path = Path(__file__).resolve().parents[2] / "src" / "collectors" / "sec" / "canon.py"
    text = canon_path.read_text(encoding="utf-8").lower()
    for forbidden in ("graph_layer", "base_confidence", "high_signal_gleaning", "allow_contract_termination", "text_llm_extraction"):
        assert forbidden not in text, f"Downstream policy concept '{forbidden}' leaked into canon.py"

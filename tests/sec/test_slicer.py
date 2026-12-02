"""Unit tests for Stage 4b lossless SEC structural section & exhibit slicer (ADR-00004)."""

from __future__ import annotations

from collectors.sec.canon import SECFormType
from collectors.sec.slicer import (
    extract_8k_item_codes,
    is_text_exhibit,
    slice_filing_sections,
    strip_html_to_text,
)


def test_slice_filing_sections_is_lossless_above_100k_chars_and_skips_toc() -> None:
    long_business = "Supply chain operations and manufacturing capacity. " * 2_500  # ~130,000 chars
    long_risks = "Risk factor disclosures including geopolitical and raw-material risk. " * 2_000  # ~140,000 chars
    filing_text = (
        "TABLE OF CONTENTS\n"
        "Item 1. Business .... 4\n"
        "Item 1A. Risk Factors .... 18\n"
        "\n"
        f"ITEM 1. BUSINESS\n{long_business}\n\n"
        f"ITEM 1A. RISK FACTORS\n{long_risks}\n"
    )

    sections = slice_filing_sections(filing_text, SECFormType.FORM_10K)
    assert "Item 1 - Business" in sections
    assert "Item 1A - Risk Factors" in sections
    assert len(sections["Item 1 - Business"]) > 125_000
    assert len(sections["Item 1A - Risk Factors"]) > 135_000
    assert long_business.strip() in sections["Item 1 - Business"]
    assert long_risks.strip() in sections["Item 1A - Risk Factors"]


def test_slice_filing_sections_falls_back_to_body_when_unstructured() -> None:
    unstructured = "Form 6-K foreign press release regarding monthly wafer shipments."
    assert slice_filing_sections(unstructured, SECFormType.FORM_6K) == {"body": unstructured}
    assert slice_filing_sections("   \n  ", SECFormType.FORM_10K) == {}


def test_extract_8k_item_codes_normalizes_and_deduplicates() -> None:
    prose = (
        "On January 15, 2026, under Item 1.01 and Item 8.01 the registrant reported a 2.05% "
        "margin change. See also ITEM 9.01 Exhibits and invalid Item 9.99."
    )
    items = extract_8k_item_codes(prose, reported_items=("8.01, 1.05", "Item 1.01"))
    assert items == ("Item 8.01", "Item 1.05", "Item 1.01", "Item 9.01")


def test_is_text_exhibit_excludes_only_binary_media_and_retains_all_contracts() -> None:
    # Retains ALL narrative/contract/XML exhibits without domain stoplists
    assert is_text_exhibit("EX-10.1", "employment_agreement.htm") is True
    assert is_text_exhibit("EX-10.2", "wafer_supply_agreement.txt") is True
    assert is_text_exhibit("EX-21.1", "subsidiaries.htm") is True
    assert is_text_exhibit("EX-99.1", "press_release.htm") is True
    assert is_text_exhibit("EX-95", "mine_safety.xml") is True

    # Excludes strictly binary media & XBRL taxonomy files
    assert is_text_exhibit("EX-101.INS", "filing_htm.xml") is False
    assert is_text_exhibit("EX-104", "cover.xml") is False
    assert is_text_exhibit("GRAPHIC", "logo.jpg") is False
    assert is_text_exhibit("EX-99.2", "presentation.pdf") is False
    assert is_text_exhibit("EX-99.3", "table.xlsx") is False
    assert is_text_exhibit("EX-99.4", "archive.zip") is False


def test_strip_html_to_text_preserves_paragraphs_and_drops_scripts() -> None:
    html = (
        "<html><head><style>body{color:black}</style><script>alert(1)</script></head>"
        "<body><h1>Item 8.01 &amp; Other Events</h1><p>First paragraph.</p>"
        "<p>Second paragraph &mdash; complete text.</p></body></html>"
    )
    cleaned = strip_html_to_text(html)
    assert "alert(1)" not in cleaned
    assert "color:black" not in cleaned
    assert "Item 8.01 & Other Events" in cleaned
    assert "First paragraph." in cleaned
    assert "Second paragraph — complete text." in cleaned

    plain = "Line 1\r\n\r\nLine 2"
    assert strip_html_to_text(plain) == "Line 1\n\nLine 2"

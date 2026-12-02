"""Universal SEC EDGAR regulatory taxonomy, statutory items, and section grammar (ADR-00004 Stage 4a).

Zero external dependencies (Python standard library only). Encodes strictly objective
SEC regulatory metadata and structural header grammars without downstream graph-layer,
LLM-gleaning, confidence-weight, or trading-calendar assumptions:
1. All 33 canonical SEC EDGAR form types across 9 regulatory categories (`SECFormType`, `SEC_FORM_CANON`).
2. All 9 tracked statutory exhibit / XBRL specifications (`SEC_EXHIBIT_CANON`).
3. All 32 statutory Form 8-K item codes (`SECForm8KItem`) and official SEC titles (`SEC_ITEM_DESCRIPTIONS`).
4. All 39 structural filing section header regexes (`SEC_SECTION_CANON`).
5. Deterministic form and Form 8-K item normalization helpers.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import re
from typing import Dict, List, Optional, Pattern, Tuple


class SECFormCategory(str, Enum):
    """Statutory regulatory taxonomy grouping SEC EDGAR filings by disclosure role."""

    CORE_PERIODIC = "CORE_PERIODIC"
    CURRENT_EVENT = "CURRENT_EVENT"
    CORPORATE_ACTION_MA_SPINOFF = "CORPORATE_ACTION_MA_SPINOFF"
    FOREIGN_COUNTERPARTY = "FOREIGN_COUNTERPARTY"
    GOVERNANCE_PROXY = "GOVERNANCE_PROXY"
    SECTOR_RAW_MATERIALS = "SECTOR_RAW_MATERIALS"
    DISTRESS_LATE_FILING = "DISTRESS_LATE_FILING"
    OWNERSHIP_INSIDER = "OWNERSHIP_INSIDER"
    CAPITAL_MARKETS_OFFERING = "CAPITAL_MARKETS_OFFERING"


class SECFormType(str, Enum):
    """Canonical SEC EDGAR form codes across periodic, current, foreign, governance, and offering filings."""

    # Core Domestic Periodic
    FORM_10K = "10-K"
    FORM_10KA = "10-K/A"
    FORM_10Q = "10-Q"
    FORM_10QA = "10-Q/A"

    # Material Current Events
    FORM_8K = "8-K"
    FORM_8KA = "8-K/A"

    # Corporate Restructuring, Spin-Offs, IPOs & M&A
    FORM_10 = "10"
    FORM_S1 = "S-1"
    FORM_F1 = "F-1"
    FORM_S4 = "S-4"
    FORM_F4 = "F-4"
    FORM_DEFM14A = "DEFM14A"
    FORM_SC_TO_T = "SC TO-T"
    FORM_SC_14D9 = "SC 14D-9"

    # Foreign Private Issuer & Canadian MJDS Filings
    FORM_20F = "20-F"
    FORM_20FA = "20-F/A"
    FORM_40F = "40-F"
    FORM_6K = "6-K"

    # Corporate Governance & Proxy
    FORM_DEF14A = "DEF 14A"

    # Specialized Disclosures & Supplemental Annual Reports
    FORM_SD = "SD"
    FORM_ARS = "ARS"

    # Late Filings & Exchange Delistings
    FORM_NT_10K = "NT 10-K"
    FORM_NT_10Q = "NT 10-Q"
    FORM_25 = "25"

    # Ownership & Insider Holdings
    FORM_4 = "4"
    FORM_13F_HR = "13F-HR"
    FORM_SC_13D = "SC 13D"
    FORM_SC_13G = "SC 13G"

    # Capital Markets & Securities Offerings
    FORM_S3 = "S-3"
    FORM_424B2 = "424B2"
    FORM_424B5 = "424B5"
    FORM_FWP = "FWP"
    FORM_D = "D"


@dataclass(frozen=True)
class SECFormSpec:
    """Pure regulatory specification for a single canonical SEC EDGAR form type."""

    form_type: SECFormType
    category: SECFormCategory
    tracked_exhibits: Tuple[str, ...]
    description: str


@dataclass(frozen=True)
class SECExhibitSpec:
    """Pure structural specification for a statutory SEC exhibit or XBRL feed."""

    exhibit_key: str
    applicable_forms: Tuple[SECFormType, ...]
    description: str


@dataclass(frozen=True)
class SECSectionSpec:
    """Structural section header boundary pattern scoped to its applicable SEC forms."""

    canonical_name: str
    header_pattern: Pattern[str]
    applicable_forms: Tuple[SECFormType, ...]


# ==============================================================================
# 1. CANONICAL SEC FORM REGISTRY (33 FORMS ACROSS 9 CATEGORIES)
# ==============================================================================

SEC_FORM_CANON: Dict[SECFormType, SECFormSpec] = {
    SECFormType.FORM_10K: SECFormSpec(
        form_type=SECFormType.FORM_10K,
        category=SECFormCategory.CORE_PERIODIC,
        tracked_exhibits=("Exhibit 21",),
        description="Annual report pursuant to Section 13 or 15(d) of the Exchange Act.",
    ),
    SECFormType.FORM_10KA: SECFormSpec(
        form_type=SECFormType.FORM_10KA,
        category=SECFormCategory.CORE_PERIODIC,
        tracked_exhibits=("Exhibit 21",),
        description="Amended annual report (restatements, delayed Part III disclosures, or Exhibit 21 updates).",
    ),
    SECFormType.FORM_10Q: SECFormSpec(
        form_type=SECFormType.FORM_10Q,
        category=SECFormCategory.CORE_PERIODIC,
        tracked_exhibits=(),
        description="Quarterly report pursuant to Section 13 or 15(d) of the Exchange Act.",
    ),
    SECFormType.FORM_10QA: SECFormSpec(
        form_type=SECFormType.FORM_10QA,
        category=SECFormCategory.CORE_PERIODIC,
        tracked_exhibits=(),
        description="Amended quarterly report pursuant to Section 13 or 15(d) of the Exchange Act.",
    ),
    SECFormType.FORM_8K: SECFormSpec(
        form_type=SECFormType.FORM_8K,
        category=SECFormCategory.CURRENT_EVENT,
        tracked_exhibits=("Exhibit 99.1",),
        description="Current report disclosing material corporate events under Exchange Act Sections 13 or 15(d).",
    ),
    SECFormType.FORM_8KA: SECFormSpec(
        form_type=SECFormType.FORM_8KA,
        category=SECFormCategory.CURRENT_EVENT,
        tracked_exhibits=("Exhibit 99.1",),
        description="Amended current report updating or supplementing a previously filed Form 8-K.",
    ),
    SECFormType.FORM_10: SECFormSpec(
        form_type=SECFormType.FORM_10,
        category=SECFormCategory.CORPORATE_ACTION_MA_SPINOFF,
        tracked_exhibits=("Exhibit 99.1", "Exhibit 10"),
        description="General form for registration of securities (including corporate spin-off Information Statements).",
    ),
    SECFormType.FORM_S1: SECFormSpec(
        form_type=SECFormType.FORM_S1,
        category=SECFormCategory.CORPORATE_ACTION_MA_SPINOFF,
        tracked_exhibits=("Exhibit 21", "Exhibit 10"),
        description="Domestic initial public offering registration statement under the Securities Act of 1933.",
    ),
    SECFormType.FORM_F1: SECFormSpec(
        form_type=SECFormType.FORM_F1,
        category=SECFormCategory.CORPORATE_ACTION_MA_SPINOFF,
        tracked_exhibits=("Exhibit 8",),
        description="Foreign Private Issuer initial public offering registration statement.",
    ),
    SECFormType.FORM_S4: SECFormSpec(
        form_type=SECFormType.FORM_S4,
        category=SECFormCategory.CORPORATE_ACTION_MA_SPINOFF,
        tracked_exhibits=("Exhibit 2",),
        description="Domestic registration statement for securities issued in business combination transactions.",
    ),
    SECFormType.FORM_F4: SECFormSpec(
        form_type=SECFormType.FORM_F4,
        category=SECFormCategory.CORPORATE_ACTION_MA_SPINOFF,
        tracked_exhibits=("Exhibit 2",),
        description="Cross-border business combination registration statement for Foreign Private Issuers.",
    ),
    SECFormType.FORM_DEFM14A: SECFormSpec(
        form_type=SECFormType.FORM_DEFM14A,
        category=SECFormCategory.CORPORATE_ACTION_MA_SPINOFF,
        tracked_exhibits=(),
        description="Definitive proxy statement relating to a merger or acquisition.",
    ),
    SECFormType.FORM_SC_TO_T: SECFormSpec(
        form_type=SECFormType.FORM_SC_TO_T,
        category=SECFormCategory.CORPORATE_ACTION_MA_SPINOFF,
        tracked_exhibits=(),
        description="Third-party tender offer statement under Schedule TO.",
    ),
    SECFormType.FORM_SC_14D9: SECFormSpec(
        form_type=SECFormType.FORM_SC_14D9,
        category=SECFormCategory.CORPORATE_ACTION_MA_SPINOFF,
        tracked_exhibits=(),
        description="Solicitation or recommendation statement filed by a target board under Schedule 14D-9.",
    ),
    SECFormType.FORM_20F: SECFormSpec(
        form_type=SECFormType.FORM_20F,
        category=SECFormCategory.FOREIGN_COUNTERPARTY,
        tracked_exhibits=("Exhibit 8",),
        description="Foreign Private Issuer annual or transition report (Items 3.D, 4, 5, and Exhibit 8).",
    ),
    SECFormType.FORM_20FA: SECFormSpec(
        form_type=SECFormType.FORM_20FA,
        category=SECFormCategory.FOREIGN_COUNTERPARTY,
        tracked_exhibits=("Exhibit 8",),
        description="Amended Foreign Private Issuer annual report.",
    ),
    SECFormType.FORM_40F: SECFormSpec(
        form_type=SECFormType.FORM_40F,
        category=SECFormCategory.FOREIGN_COUNTERPARTY,
        tracked_exhibits=("Exhibit 99.1",),
        description="Canadian MJDS annual report incorporating Annual Information Form and MD&A.",
    ),
    SECFormType.FORM_6K: SECFormSpec(
        form_type=SECFormType.FORM_6K,
        category=SECFormCategory.FOREIGN_COUNTERPARTY,
        tracked_exhibits=("Exhibit 99.1",),
        description="Foreign Private Issuer report of foreign issuer pursuant to Rules 13a-16 or 15d-16.",
    ),
    SECFormType.FORM_DEF14A: SECFormSpec(
        form_type=SECFormType.FORM_DEF14A,
        category=SECFormCategory.GOVERNANCE_PROXY,
        tracked_exhibits=(),
        description="Definitive annual proxy statement covering governance, directors, and Reg S-K Item 404.",
    ),
    SECFormType.FORM_SD: SECFormSpec(
        form_type=SECFormType.FORM_SD,
        category=SECFormCategory.SECTOR_RAW_MATERIALS,
        tracked_exhibits=(),
        description="Specialized Disclosure Report pursuant to Dodd-Frank Section 1502 (conflict minerals).",
    ),
    SECFormType.FORM_ARS: SECFormSpec(
        form_type=SECFormType.FORM_ARS,
        category=SECFormCategory.SECTOR_RAW_MATERIALS,
        tracked_exhibits=(),
        description="Annual Report to Security Holders.",
    ),
    SECFormType.FORM_NT_10K: SECFormSpec(
        form_type=SECFormType.FORM_NT_10K,
        category=SECFormCategory.DISTRESS_LATE_FILING,
        tracked_exhibits=(),
        description="Notification of inability to timely file Form 10-K (Form 12b-25).",
    ),
    SECFormType.FORM_NT_10Q: SECFormSpec(
        form_type=SECFormType.FORM_NT_10Q,
        category=SECFormCategory.DISTRESS_LATE_FILING,
        tracked_exhibits=(),
        description="Notification of inability to timely file Form 10-Q (Form 12b-25).",
    ),
    SECFormType.FORM_25: SECFormSpec(
        form_type=SECFormType.FORM_25,
        category=SECFormCategory.DISTRESS_LATE_FILING,
        tracked_exhibits=(),
        description="Notification of removal from listing and/or registration under Section 12(b).",
    ),
    SECFormType.FORM_4: SECFormSpec(
        form_type=SECFormType.FORM_4,
        category=SECFormCategory.OWNERSHIP_INSIDER,
        tracked_exhibits=(),
        description="Statement of changes in beneficial ownership of securities (Section 16 XML).",
    ),
    SECFormType.FORM_13F_HR: SECFormSpec(
        form_type=SECFormType.FORM_13F_HR,
        category=SECFormCategory.OWNERSHIP_INSIDER,
        tracked_exhibits=(),
        description="Quarterly institutional investment manager holdings report (Section 13(f) XML).",
    ),
    SECFormType.FORM_SC_13D: SECFormSpec(
        form_type=SECFormType.FORM_SC_13D,
        category=SECFormCategory.OWNERSHIP_INSIDER,
        tracked_exhibits=(),
        description="General statement of acquisition of >5% beneficial ownership (Schedule 13D).",
    ),
    SECFormType.FORM_SC_13G: SECFormSpec(
        form_type=SECFormType.FORM_SC_13G,
        category=SECFormCategory.OWNERSHIP_INSIDER,
        tracked_exhibits=(),
        description="Passive statement of >5% beneficial ownership (Schedule 13G).",
    ),
    SECFormType.FORM_S3: SECFormSpec(
        form_type=SECFormType.FORM_S3,
        category=SECFormCategory.CAPITAL_MARKETS_OFFERING,
        tracked_exhibits=(),
        description="Shelf registration statement under the Securities Act of 1933.",
    ),
    SECFormType.FORM_424B2: SECFormSpec(
        form_type=SECFormType.FORM_424B2,
        category=SECFormCategory.CAPITAL_MARKETS_OFFERING,
        tracked_exhibits=(),
        description="Prospectus pricing supplement filed pursuant to Rule 424(b)(2).",
    ),
    SECFormType.FORM_424B5: SECFormSpec(
        form_type=SECFormType.FORM_424B5,
        category=SECFormCategory.CAPITAL_MARKETS_OFFERING,
        tracked_exhibits=(),
        description="Prospectus supplement for debt or equity shelf takedowns under Rule 424(b)(5).",
    ),
    SECFormType.FORM_FWP: SECFormSpec(
        form_type=SECFormType.FORM_FWP,
        category=SECFormCategory.CAPITAL_MARKETS_OFFERING,
        tracked_exhibits=(),
        description="Free Writing Prospectus filed under Securities Act Rule 433.",
    ),
    SECFormType.FORM_D: SECFormSpec(
        form_type=SECFormType.FORM_D,
        category=SECFormCategory.CAPITAL_MARKETS_OFFERING,
        tracked_exhibits=(),
        description="Notice of exempt offering of securities under Regulation D.",
    ),
}


# ==============================================================================
# 2. TRACKED STATUTORY EXHIBITS & XBRL FEEDS (9 ENTRIES)
# ==============================================================================

SEC_EXHIBIT_CANON: Dict[str, SECExhibitSpec] = {
    "Exhibit 21": SECExhibitSpec(
        exhibit_key="Exhibit 21",
        applicable_forms=(SECFormType.FORM_10K, SECFormType.FORM_10KA, SECFormType.FORM_S1),
        description="Statutory schedule of registrant subsidiaries (Reg S-K Item 601(b)(21)).",
    ),
    "Exhibit 99.1": SECExhibitSpec(
        exhibit_key="Exhibit 99.1",
        applicable_forms=(
            SECFormType.FORM_8K,
            SECFormType.FORM_8KA,
            SECFormType.FORM_6K,
            SECFormType.FORM_40F,
            SECFormType.FORM_10,
        ),
        description="Additional exhibits including press releases, Canadian 40-F AIFs, and spin-off Information Statements.",
    ),
    "Exhibit 10": SECExhibitSpec(
        exhibit_key="Exhibit 10",
        applicable_forms=(
            SECFormType.FORM_10K,
            SECFormType.FORM_10KA,
            SECFormType.FORM_10Q,
            SECFormType.FORM_10QA,
            SECFormType.FORM_8K,
            SECFormType.FORM_8KA,
            SECFormType.FORM_10,
            SECFormType.FORM_S1,
        ),
        description="Material contracts filed under Reg S-K Item 601(b)(10).",
    ),
    "Exhibit 101 / XBRL": SECExhibitSpec(
        exhibit_key="Exhibit 101 / XBRL",
        applicable_forms=(
            SECFormType.FORM_10K,
            SECFormType.FORM_10KA,
            SECFormType.FORM_10Q,
            SECFormType.FORM_10QA,
            SECFormType.FORM_20F,
        ),
        description="Inline XBRL financial statements and EDGAR CompanyFacts JSON feed.",
    ),
    "Exhibit 8": SECExhibitSpec(
        exhibit_key="Exhibit 8",
        applicable_forms=(SECFormType.FORM_20F, SECFormType.FORM_20FA, SECFormType.FORM_F1),
        description="Foreign Private Issuer significant subsidiaries schedule (Form 20-F Exhibit 8).",
    ),
    "Exhibit 2": SECExhibitSpec(
        exhibit_key="Exhibit 2",
        applicable_forms=(
            SECFormType.FORM_8K,
            SECFormType.FORM_S4,
            SECFormType.FORM_F4,
            SECFormType.FORM_10K,
            SECFormType.FORM_DEFM14A,
        ),
        description="Plan of acquisition, reorganization, arrangement, liquidation, or succession.",
    ),
    "Exhibit 95": SECExhibitSpec(
        exhibit_key="Exhibit 95",
        applicable_forms=(SECFormType.FORM_10K, SECFormType.FORM_10Q),
        description="Mine Safety Disclosures pursuant to Dodd-Frank Section 1503.",
    ),
    "Exhibit 96": SECExhibitSpec(
        exhibit_key="Exhibit 96",
        applicable_forms=(SECFormType.FORM_10K, SECFormType.FORM_20F),
        description="Technical Report Summary for mining properties under Reg S-K Subpart 1300.",
    ),
    "Exhibit 4": SECExhibitSpec(
        exhibit_key="Exhibit 4",
        applicable_forms=(SECFormType.FORM_10K, SECFormType.FORM_8K),
        description="Instruments defining rights of security holders, including indentures.",
    ),
}


# ==============================================================================
# 3. STATUTORY FORM 8-K ITEM CANON (32 ITEMS ACROSS 9 SECTIONS)
# ==============================================================================

class SECForm8KItem(str, Enum):
    """Exhaustive statutory SEC Form 8-K item codes across all 9 statutory sections."""

    # Section 1: Registrant's Business and Operations
    ITEM_1_01 = "Item 1.01"
    ITEM_1_02 = "Item 1.02"
    ITEM_1_03 = "Item 1.03"
    ITEM_1_04 = "Item 1.04"
    ITEM_1_05 = "Item 1.05"
    # Section 2: Financial Information
    ITEM_2_01 = "Item 2.01"
    ITEM_2_02 = "Item 2.02"
    ITEM_2_03 = "Item 2.03"
    ITEM_2_04 = "Item 2.04"
    ITEM_2_05 = "Item 2.05"
    ITEM_2_06 = "Item 2.06"
    # Section 3: Securities and Trading Markets
    ITEM_3_01 = "Item 3.01"
    ITEM_3_02 = "Item 3.02"
    ITEM_3_03 = "Item 3.03"
    # Section 4: Accountants and Financial Statements
    ITEM_4_01 = "Item 4.01"
    ITEM_4_02 = "Item 4.02"
    # Section 5: Corporate Governance and Management
    ITEM_5_01 = "Item 5.01"
    ITEM_5_02 = "Item 5.02"
    ITEM_5_03 = "Item 5.03"
    ITEM_5_04 = "Item 5.04"
    ITEM_5_05 = "Item 5.05"
    ITEM_5_06 = "Item 5.06"
    ITEM_5_07 = "Item 5.07"
    ITEM_5_08 = "Item 5.08"
    # Section 6: Asset-Backed Securities
    ITEM_6_01 = "Item 6.01"
    ITEM_6_02 = "Item 6.02"
    ITEM_6_03 = "Item 6.03"
    ITEM_6_04 = "Item 6.04"
    ITEM_6_05 = "Item 6.05"
    # Section 7: Regulation FD
    ITEM_7_01 = "Item 7.01"
    # Section 8: Other Events
    ITEM_8_01 = "Item 8.01"
    # Section 9: Financial Statements and Exhibits
    ITEM_9_01 = "Item 9.01"


SEC_ITEM_DESCRIPTIONS: Dict[str, str] = {
    "Item 1.01": "Entry into a Material Definitive Agreement",
    "Item 1.02": "Termination of a Material Definitive Agreement",
    "Item 1.03": "Bankruptcy or Receivership",
    "Item 1.04": "Mine Safety - Reporting of Shutdowns and Violations",
    "Item 1.05": "Material Cybersecurity Incidents",
    "Item 2.01": "Completion of Acquisition or Disposition of Assets",
    "Item 2.02": "Results of Operations and Financial Condition",
    "Item 2.03": "Creation of a Direct Financial Obligation",
    "Item 2.04": "Triggering Events That Accelerate or Increase a Direct Financial Obligation",
    "Item 2.05": "Costs Associated with Exit or Disposal Activities",
    "Item 2.06": "Material Impairments",
    "Item 3.01": "Notice of Delisting or Failure to Satisfy a Continued Listing Rule",
    "Item 3.02": "Unregistered Sales of Equity Securities",
    "Item 3.03": "Material Modification to Rights of Security Holders",
    "Item 4.01": "Changes in Registrant's Certifying Accountant",
    "Item 4.02": "Non-Reliance on Previously Issued Financial Statements",
    "Item 5.01": "Changes in Control of Registrant",
    "Item 5.02": "Departure of Directors or Certain Officers; Election of Directors",
    "Item 5.03": "Amendments to Articles of Incorporation or Bylaws",
    "Item 5.04": "Temporary Suspension of Trading Under Employee Benefit Plans",
    "Item 5.05": "Amendments to the Registrant's Code of Ethics",
    "Item 5.06": "Change in Shell Company Status",
    "Item 5.07": "Submission of Matters to a Vote of Security Holders",
    "Item 5.08": "Shareholder Director Nominations",
    "Item 6.01": "ABS Informational and Computational Material",
    "Item 6.02": "Change of Servicer or Trustee",
    "Item 6.03": "Change in Credit Enhancement or External Support",
    "Item 6.04": "Failure to Make a Required Distribution",
    "Item 6.05": "Securities Act Updating Disclosure",
    "Item 7.01": "Regulation FD Disclosure",
    "Item 8.01": "Other Events",
    "Item 9.01": "Financial Statements and Exhibits",
}


# ==============================================================================
# 4. STRUCTURAL FILING SECTION HEADER GRAMMAR (39 SECTIONS)
# ==============================================================================

_PERIODIC_FORMS: Tuple[SECFormType, ...] = (
    SECFormType.FORM_10K,
    SECFormType.FORM_10KA,
    SECFormType.FORM_10Q,
    SECFormType.FORM_10QA,
)
_CURRENT_8K_FORMS: Tuple[SECFormType, ...] = (
    SECFormType.FORM_8K,
    SECFormType.FORM_8KA,
)
_FPI_20F_FORMS: Tuple[SECFormType, ...] = (
    SECFormType.FORM_20F,
    SECFormType.FORM_20FA,
)

SEC_SECTION_CANON: Tuple[SECSectionSpec, ...] = (
    # Form 10-K / 10-Q Sections
    SECSectionSpec(
        canonical_name="Item 1 - Business",
        header_pattern=re.compile(r"(?:\n|^)\s*(?:ITEM\s+1[.\s–—\-]+BUSINESS\b)", re.IGNORECASE),
        applicable_forms=_PERIODIC_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 1A - Risk Factors",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:(?:PART\s+II[,\s–—\-]+)?ITEM\s+1A[.\s–—\-]+RISK\s+FACTORS\b)",
            re.IGNORECASE,
        ),
        applicable_forms=_PERIODIC_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 1B - Unresolved Staff Comments",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:ITEM\s+1B[.\s–—\-]+UNRESOLVED\s+STAFF\s+COMMENTS\b)",
            re.IGNORECASE,
        ),
        applicable_forms=_PERIODIC_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 1C - Cybersecurity",
        header_pattern=re.compile(r"(?:\n|^)\s*(?:ITEM\s+1C[.\s–—\-]+CYBERSECURITY\b)", re.IGNORECASE),
        applicable_forms=(SECFormType.FORM_10K, SECFormType.FORM_10KA),
    ),
    SECSectionSpec(
        canonical_name="Item 2 - Properties",
        header_pattern=re.compile(r"(?:\n|^)\s*(?:ITEM\s+2[.\s–—\-]+PROPERTIES\b)", re.IGNORECASE),
        applicable_forms=_PERIODIC_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 3 - Legal Proceedings",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:(?:ITEM\s+3|PART\s+II[,\s–—\-]+ITEM\s+1)[.\s–—\-]+LEGAL\s+PROCEEDINGS\b)",
            re.IGNORECASE,
        ),
        applicable_forms=_PERIODIC_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 4 - Mine Safety Disclosures",
        header_pattern=re.compile(r"(?:\n|^)\s*(?:ITEM\s+4[.\s–—\-]+MINE\s+SAFETY\b)", re.IGNORECASE),
        applicable_forms=_PERIODIC_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 7 - Management Discussion and Analysis",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:(?:ITEM\s+7|PART\s+I[,\s–—\-]+ITEM\s+2)[.\s–—\-]+MANAGEMENT(?:'S)?\s+DISCUSSION\s+AND\s+ANALYSIS\b)",
            re.IGNORECASE,
        ),
        applicable_forms=_PERIODIC_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 7A - Quantitative and Qualitative Disclosures",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:(?:ITEM\s+7A|PART\s+I[,\s–—\-]+ITEM\s+3)[.\s–—\-]+QUANTITATIVE\s+AND\s+QUALITATIVE\s+DISCLOSURES\b)",
            re.IGNORECASE,
        ),
        applicable_forms=_PERIODIC_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 8 - Financial Statements",
        header_pattern=re.compile(r"(?:\n|^)\s*(?:ITEM\s+8[.\s–—\-]+FINANCIAL\s+STATEMENTS\b)", re.IGNORECASE),
        applicable_forms=_PERIODIC_FORMS,
    ),
    # Form 8-K Sections
    SECSectionSpec(
        canonical_name="Item 1.01 - Entry into Material Agreement",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:ITEM\s+1\.01[.\s–—\-]+ENTRY\s+INTO\s+A\s+MATERIAL\s+DEFINITIVE\s+AGREEMENT\b)",
            re.IGNORECASE,
        ),
        applicable_forms=_CURRENT_8K_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 1.02 - Termination of Material Agreement",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:ITEM\s+1\.02[.\s–—\-]+TERMINATION\s+OF\s+A\s+MATERIAL\s+DEFINITIVE\s+AGREEMENT\b)",
            re.IGNORECASE,
        ),
        applicable_forms=_CURRENT_8K_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 1.03 - Bankruptcy or Receivership",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:ITEM\s+1\.03[.\s–—\-]+BANKRUPTCY\s+OR\s+RECEIVERSHIP\b)",
            re.IGNORECASE,
        ),
        applicable_forms=_CURRENT_8K_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 1.04 - Mine Safety Shutdowns",
        header_pattern=re.compile(r"(?:\n|^)\s*(?:ITEM\s+1\.04[.\s–—\-]+MINE\s+SAFETY\b)", re.IGNORECASE),
        applicable_forms=_CURRENT_8K_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 1.05 - Material Cybersecurity Incidents",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:ITEM\s+1\.05[.\s–—\-]+MATERIAL\s+CYBERSECURITY\s+INCIDENTS?\b)",
            re.IGNORECASE,
        ),
        applicable_forms=_CURRENT_8K_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 2.01 - Completion of Acquisition or Disposition",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:ITEM\s+2\.01[.\s–—\-]+COMPLETION\s+OF\s+ACQUISITION\s+OR\s+DISPOSITION\b)",
            re.IGNORECASE,
        ),
        applicable_forms=_CURRENT_8K_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 2.02 - Results of Operations",
        header_pattern=re.compile(r"(?:\n|^)\s*(?:ITEM\s+2\.02[.\s–—\-]+RESULTS\s+OF\s+OPERATIONS\b)", re.IGNORECASE),
        applicable_forms=_CURRENT_8K_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 2.04 - Acceleration of Financial Obligations",
        header_pattern=re.compile(r"(?:\n|^)\s*(?:ITEM\s+2\.04[.\s–—\-]+TRIGGERING\s+EVENTS\b)", re.IGNORECASE),
        applicable_forms=_CURRENT_8K_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 2.05 - Exit or Disposal Activities",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:ITEM\s+2\.05[.\s–—\-]+COSTS\s+ASSOCIATED\s+WITH\s+EXIT\b)",
            re.IGNORECASE,
        ),
        applicable_forms=_CURRENT_8K_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 2.06 - Material Impairments",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:ITEM\s+2\.06[.\s–—\-]+MATERIAL\s+IMPAIRMENTS?\b)",
            re.IGNORECASE,
        ),
        applicable_forms=_CURRENT_8K_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 7.01 - Regulation FD Disclosure",
        header_pattern=re.compile(r"(?:\n|^)\s*(?:ITEM\s+7\.01[.\s–—\-]+REGULATION\s+FD\b)", re.IGNORECASE),
        applicable_forms=_CURRENT_8K_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 8.01 - Other Events",
        header_pattern=re.compile(r"(?:\n|^)\s*(?:ITEM\s+8\.01[.\s–—\-]+OTHER\s+EVENTS\b)", re.IGNORECASE),
        applicable_forms=_CURRENT_8K_FORMS,
    ),
    # Exhibits (10 & 21) & Foreign 20-F / 40-F Sections
    SECSectionSpec(
        canonical_name="Exhibit 10 - Material Contract",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:EXHIBIT\s+10(?:\.\d+)?\b[.\s–—\-]+MATERIAL\s+CONTRACT\b)",
            re.IGNORECASE,
        ),
        applicable_forms=(
            SECFormType.FORM_10K,
            SECFormType.FORM_10KA,
            SECFormType.FORM_10Q,
            SECFormType.FORM_10QA,
            SECFormType.FORM_8K,
            SECFormType.FORM_8KA,
            SECFormType.FORM_10,
            SECFormType.FORM_S1,
        ),
    ),
    SECSectionSpec(
        canonical_name="Exhibit 21 - Subsidiaries",
        header_pattern=re.compile(r"(?:\n|^)\s*(?:EXHIBIT\s+21(?:\.1)?[.\s–—\-]+SUBSIDIARIES\b)", re.IGNORECASE),
        applicable_forms=(SECFormType.FORM_10K, SECFormType.FORM_10KA, SECFormType.FORM_S1),
    ),
    SECSectionSpec(
        canonical_name="Item 3.D - Risk Factors (20-F)",
        header_pattern=re.compile(r"(?:\n|^)\s*(?:ITEM\s+3\.?D[.\s–—\-]+RISK\s+FACTORS\b)", re.IGNORECASE),
        applicable_forms=_FPI_20F_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 4 - Information on the Company (20-F)",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:ITEM\s+4[.\s–—\-]+INFORMATION\s+ON\s+THE\s+COMPANY\b)",
            re.IGNORECASE,
        ),
        applicable_forms=_FPI_20F_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Item 5 - Operating and Financial Review (20-F)",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:ITEM\s+5[.\s–—\-]+OPERATING\s+AND\s+FINANCIAL\s+REVIEW\b)",
            re.IGNORECASE,
        ),
        applicable_forms=_FPI_20F_FORMS,
    ),
    SECSectionSpec(
        canonical_name="Exhibit 8 - Significant Subsidiaries (20-F)",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:EXHIBIT\s+8(?:\.1)?\b[.\s–—\-]+(?:SIGNIFICANT\s+)?SUBSIDIARIES\b)",
            re.IGNORECASE,
        ),
        applicable_forms=(SECFormType.FORM_20F, SECFormType.FORM_20FA, SECFormType.FORM_F1),
    ),
    SECSectionSpec(
        canonical_name="Annual Information Form (40-F)",
        header_pattern=re.compile(r"(?:\n|^)\s*(?:ANNUAL\s+INFORMATION\s+FORM\b)", re.IGNORECASE),
        applicable_forms=(SECFormType.FORM_40F,),
    ),
    # Corporate Actions, Spin-Offs, IPOs, M&A & Exhibit 2
    SECSectionSpec(
        canonical_name="Information Statement - Spin-Off Overview (Form 10)",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:INFORMATION\s+STATEMENT\b|THE\s+SEPARATION\s+AND\s+DISTRIBUTION\b|TRANSITION\s+SERVICES\s+AGREEMENT\b)",
            re.IGNORECASE,
        ),
        applicable_forms=(SECFormType.FORM_10,),
    ),
    SECSectionSpec(
        canonical_name="Prospectus Business Overview (S-1/F-1)",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:PROSPECTUS\s+SUMMARY\b|OUR\s+BUSINESS\b|INDUSTRY\s+AND\s+SUPPLIERS\b)",
            re.IGNORECASE,
        ),
        applicable_forms=(SECFormType.FORM_S1, SECFormType.FORM_F1),
    ),
    SECSectionSpec(
        canonical_name="Merger Summary & Regulatory Approvals (S-4/F-4/DEFM14A)",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:SUMMARY\s+OF\s+THE\s+MERGER\b|REGULATORY\s+APPROVALS\b|THE\s+MERGER\s+AGREEMENT\b|ANTITRUST\s+MATTERS\b)",
            re.IGNORECASE,
        ),
        applicable_forms=(SECFormType.FORM_S4, SECFormType.FORM_F4, SECFormType.FORM_DEFM14A),
    ),
    SECSectionSpec(
        canonical_name="Tender Offer Terms & Recommendation (SC TO-T/SC 14D-9)",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:THE\s+TENDER\s+OFFER\b|SOLICITATION\s+OR\s+RECOMMENDATION\b|REASONS\s+FOR\s+THE\s+RECOMMENDATION\b)",
            re.IGNORECASE,
        ),
        applicable_forms=(SECFormType.FORM_SC_TO_T, SECFormType.FORM_SC_14D9),
    ),
    SECSectionSpec(
        canonical_name="Exhibit 2 - Plan of Acquisition, Merger or Divestiture",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:EXHIBIT\s+2(?:\.\d+)?\b[.\s–—\-]+(?:AGREEMENT\s+AND\s+)?PLAN\s+OF\s+(?:ACQUISITION|MERGER|REORGANIZATION|SEPARATION|DIVESTITURE)\b)",
            re.IGNORECASE,
        ),
        applicable_forms=(
            SECFormType.FORM_8K,
            SECFormType.FORM_S4,
            SECFormType.FORM_F4,
            SECFormType.FORM_10K,
            SECFormType.FORM_DEFM14A,
        ),
    ),
    # Governance, Specialized Disclosure, Late Filings & Mining Exhibits
    SECSectionSpec(
        canonical_name="Governance - Board & Item 404 Related-Party (DEF 14A)",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:BOARD\s+OF\s+DIRECTORS\b|CERTAIN\s+RELATIONSHIPS\s+AND\s+RELATED\s+(?:PERSON|PARTY)\s+TRANSACTIONS\b|ITEM\s+404\b)",
            re.IGNORECASE,
        ),
        applicable_forms=(SECFormType.FORM_DEF14A,),
    ),
    SECSectionSpec(
        canonical_name="Conflict Minerals Disclosure (Form SD)",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:CONFLICT\s+MINERALS\s+(?:DISCLOSURE|REPORT)\b|SECTION\s+1\.\d+\s*[-–—.]\s*CONFLICT\s+MINERALS\b)",
            re.IGNORECASE,
        ),
        applicable_forms=(SECFormType.FORM_SD,),
    ),
    SECSectionSpec(
        canonical_name="Late Filing Narrative Explanation (NT 10-K/NT 10-Q)",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:PART\s+III\s*[-–—.]\s*NARRATIVE\b|EXPLANATION\s+OF\s+INABILITY\s+TO\s+TIMELY\s+FILE\b)",
            re.IGNORECASE,
        ),
        applicable_forms=(SECFormType.FORM_NT_10K, SECFormType.FORM_NT_10Q),
    ),
    SECSectionSpec(
        canonical_name="Exhibit 95 - Mine Safety Disclosures",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:EXHIBIT\s+95(?:\.\d+)?\b[.\s–—\-]+MINE\s+SAFETY\b|MINE\s+SAFETY\s+DISCLOSURES?\b)",
            re.IGNORECASE,
        ),
        applicable_forms=(SECFormType.FORM_10K, SECFormType.FORM_10Q),
    ),
    SECSectionSpec(
        canonical_name="Exhibit 96 - Mining Technical Report Summary",
        header_pattern=re.compile(
            r"(?:\n|^)\s*(?:EXHIBIT\s+96(?:\.\d+)?\b[.\s–—\-]+(?:MINING\s+)?TECHNICAL\s+REPORT\s+SUMMARY\b)",
            re.IGNORECASE,
        ),
        applicable_forms=(SECFormType.FORM_10K, SECFormType.FORM_20F),
    ),
)

_FORM_ALIASES: Dict[str, str] = {
    "10K": SECFormType.FORM_10K.value,
    "10K/A": SECFormType.FORM_10KA.value,
    "10Q": SECFormType.FORM_10Q.value,
    "10Q/A": SECFormType.FORM_10QA.value,
    "8K": SECFormType.FORM_8K.value,
    "8K/A": SECFormType.FORM_8KA.value,
    "20F": SECFormType.FORM_20F.value,
    "20F/A": SECFormType.FORM_20FA.value,
    "40F": SECFormType.FORM_40F.value,
    "6K": SECFormType.FORM_6K.value,
    "FORM4": SECFormType.FORM_4.value,
    "10-12B": SECFormType.FORM_10.value,
    "10-12B/A": SECFormType.FORM_10.value,
    "10-12G": SECFormType.FORM_10.value,
    "10-12G/A": SECFormType.FORM_10.value,
    "S-1/A": SECFormType.FORM_S1.value,
    "F-1/A": SECFormType.FORM_F1.value,
    "S-4/A": SECFormType.FORM_S4.value,
    "F-4/A": SECFormType.FORM_F4.value,
    "SC TO-T/A": SECFormType.FORM_SC_TO_T.value,
    "SCTO-T": SECFormType.FORM_SC_TO_T.value,
    "SC 14D9": SECFormType.FORM_SC_14D9.value,
    "SC 14D-9/A": SECFormType.FORM_SC_14D9.value,
    "SC14D9": SECFormType.FORM_SC_14D9.value,
    "DEF14A": SECFormType.FORM_DEF14A.value,
    "DEF 14A/A": SECFormType.FORM_DEF14A.value,
    "DEF14A/A": SECFormType.FORM_DEF14A.value,
    "SD/A": SECFormType.FORM_SD.value,
    "SC13D": SECFormType.FORM_SC_13D.value,
    "SC13G": SECFormType.FORM_SC_13G.value,
    "13F": SECFormType.FORM_13F_HR.value,
    "NT10-K": SECFormType.FORM_NT_10K.value,
    "NT 10-K/A": SECFormType.FORM_NT_10K.value,
    "NT10-K/A": SECFormType.FORM_NT_10K.value,
    "NT10-Q": SECFormType.FORM_NT_10Q.value,
    "NT 10-Q/A": SECFormType.FORM_NT_10Q.value,
    "NT10-Q/A": SECFormType.FORM_NT_10Q.value,
    "25-NSE": SECFormType.FORM_25.value,
    "25/A": SECFormType.FORM_25.value,
}

_FORM_VALUE_MAP: Dict[str, SECFormType] = {ft.value: ft for ft in SECFormType}
_ITEM_CODE_RE = re.compile(r"(?:^|\b)(?:item\s+)?(\d+\.\d{2})\b", re.IGNORECASE)
_ITEM_VALUE_BY_CODE: Dict[str, SECForm8KItem] = {
    item.value.split()[-1]: item for item in SECForm8KItem
}


# ==============================================================================
# 5. CANONICAL HELPER FUNCTIONS
# ==============================================================================

def normalize_form_type(raw: Optional[str], *, default: str = "") -> str:
    """Normalize raw EDGAR form strings (e.g., 'SEC Form 8-K', 'form4', '10k') to canonical codes."""
    if raw is None:
        return default
    cleaned = re.sub(r"\s+", " ", str(raw).strip().upper())
    if cleaned.startswith("SEC "):
        cleaned = cleaned[4:].strip()
    if cleaned.startswith("FORM "):
        cleaned = cleaned[5:].strip()
    if not cleaned:
        return default
    return _FORM_ALIASES.get(cleaned, cleaned)


def get_form_spec(form_type: Optional[str | SECFormType]) -> Optional[SECFormSpec]:
    """Look up the canonical `SECFormSpec` for a form string or `SECFormType`, if registered."""
    if isinstance(form_type, SECFormType):
        return SEC_FORM_CANON.get(form_type)
    normalized = normalize_form_type(form_type)
    enum_val = _FORM_VALUE_MAP.get(normalized)
    return SEC_FORM_CANON.get(enum_val) if enum_val is not None else None


def get_forms_by_category(category: SECFormCategory) -> Tuple[SECFormType, ...]:
    """Return all canonical `SECFormType` entries belonging to `category`."""
    return tuple(spec.form_type for spec in SEC_FORM_CANON.values() if spec.category == category)


def get_section_patterns(form_type: Optional[str | SECFormType] = None) -> List[Tuple[str, Pattern[str]]]:
    """Return compiled `(canonical_name, header_pattern)` tuples applicable to `form_type`."""
    if form_type is None:
        return [(spec.canonical_name, spec.header_pattern) for spec in SEC_SECTION_CANON]
    target: Optional[SECFormType]
    if isinstance(form_type, SECFormType):
        target = form_type
    else:
        target = _FORM_VALUE_MAP.get(normalize_form_type(form_type))
    if target is None:
        return [(spec.canonical_name, spec.header_pattern) for spec in SEC_SECTION_CANON]
    return [
        (spec.canonical_name, spec.header_pattern)
        for spec in SEC_SECTION_CANON
        if target in spec.applicable_forms
    ]


def normalize_8k_item_code(raw: str) -> Optional[str]:
    """Normalize a Form 8-K item reference (e.g., `'8.01'` or `'ITEM 1.01'`) to canonical `'Item X.XX'`."""
    match = _ITEM_CODE_RE.search(raw.strip())
    if match is None:
        return None
    item = _ITEM_VALUE_BY_CODE.get(match.group(1))
    return item.value if item is not None else None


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

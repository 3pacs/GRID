"""The D1 listing-venue rule under the G15 exception (analysis/d1_listing_venue.py; #1129, owner ruling 2026-12-11).

Synthetic filings only: no network, no database, no price. The document snippets follow the layouts of real EDGAR
filings (8-A12B tables, Form 25 and 25-NSE notices, 8-K covers), shortened.
"""

from __future__ import annotations

import dataclasses
from datetime import datetime, timedelta, timezone

import pytest

from analysis import d1_listing_venue as V

UTC = timezone.utc
T0 = datetime(2015, 6, 1, 14, 0, tzinfo=UTC)


def at(days: float) -> datetime:
    return T0 + timedelta(days=days)


# ---------------------------------------------------------------------------------------------- titles and venues


@pytest.mark.parametrize("title, expect", [
    ("Common Stock, $0.01 par value per share", True),
    ("Class A Common Stock", True),
    ("Common", True),
    ("Ordinary Shares, nominal value $0.0001", True),
    ("Common Stock Purchase Rights", False),
    ("Preferred Stock Purchase Rights", False),
    ("Warrants, each exercisable for one share of Common Stock", False),
    ("Units, each consisting of one share of Class A common stock and one-half of one warrant", False),
    ("5.25% Senior Notes due 2030", False),
    ("Depositary Shares, each representing 1/1000th of a share of Series A Preferred Stock", False),
    ("Floating Rate Notes due 2026", False),
    ("Beneficial interests", False),
    ("", None),
])
def test_classify_title(title, expect):
    assert V.classify_title(title) is expect


@pytest.mark.parametrize("text, names", [
    ("The Nasdaq Stock Market LLC", ["Nasdaq"]),
    ("The Nasdaq Global Select Market", ["Nasdaq"]),
    ("NYSE American LLC", ["NYSE American"]),
    ("NYSE MKT", ["NYSE American"]),
    ("New York Stock Exchange", ["NYSE"]),
    ("NYSE Arca, Inc.", ["NYSE Arca"]),
    ("New York Stock Exchange and Chicago Stock Exchange", ["NYSE", "NYSE Chicago"]),
    ("Cboe BZX Exchange, Inc.", ["Cboe BZX"]),
    ("OTC Pink Market", [V.OTC]),
    ("OTC Bulletin Board", [V.OTC]),
    ("OTCQX", [V.OTC]),
])
def test_exchanges_in_normalizes_and_never_double_counts(text, names):
    assert [n for _, _, n in V.exchanges_in(text)] == names


def test_city_names_are_read_only_inside_a_table_when_full_names_are_absent():
    assert V.exchanges_in("Offices in New York, New York") == []
    rows = V.table_rows("Common Stock New York Pacific")
    assert [(r.common, r.exchange) for r in rows] == [(True, "NYSE"), (True, "NYSE Arca")]


# ---------------------------------------------------------------------------------------------- 8-A12B

_8A = ("<html><body><p>FORM 8-A FOR REGISTRATION OF CERTAIN CLASSES OF SECURITIES PURSUANT TO SECTION 12(b) OR (g)</p>"
       "<p>If this form relates to the registration of a class of securities pursuant to Section 12(b) ... check the "
       "following box. x</p><p>Securities to be registered pursuant to Section 12(b) of the Act:</p>"
       "<table><tr><td>Title of each class to be so registered</td><td>Name of each exchange on which each class is to "
       "be registered</td></tr>{rows}</table><p>Securities to be registered pursuant to Section 12(g) of the Act: None"
       "</p><p>Item 1. Description of Registrant's Securities to be Registered.</p></body></html>")


def _8a(rows: str) -> str:
    return _8A.format(rows=rows)


def test_8a12b_common_on_an_exchange_is_a_registration():
    ev = V.parse_8a12b(T0, _8a("<tr><td>Common Stock, $0.001 par value</td><td>The Nasdaq Stock Market LLC</td></tr>"))
    assert (ev.kind, ev.exchanges) == ("REG", frozenset({"Nasdaq"}))


def test_8a12b_spac_registers_its_class_a_common_among_units_and_warrants():
    rows = ("<tr><td>Units, each consisting of one share of Class A common stock and one-half of one redeemable "
            "warrant</td><td>The Nasdaq Stock Market LLC</td></tr><tr><td>Class A common stock, par value $0.0001 "
            "per share</td><td>The Nasdaq Stock Market LLC</td></tr><tr><td>Redeemable warrants</td><td>The Nasdaq "
            "Stock Market LLC</td></tr>")
    ev = V.parse_8a12b(T0, _8a(rows))
    assert (ev.kind, ev.exchanges) == ("REG", frozenset({"Nasdaq"}))


def test_8a12b_rights_or_notes_only_is_not_evidence_about_common():
    for rows in ("<tr><td>Preferred Stock Purchase Rights</td><td>New York Stock Exchange</td></tr>",
                 "<tr><td>4.125% Notes due 2031</td><td>New York Stock Exchange</td></tr>"):
        assert V.parse_8a12b(T0, _8a(rows)).kind == "NONE"


def test_8a12b_title_wrapped_around_the_exchange_column_is_read_whole():
    # 1997-style text: "Common Stock Purchase  New York Stock Exchange  Rights"
    text = ("Securities to be registered pursuant to Section 12(b) of the Act: Title of each class Name of each exchange "
            "on which to be so registered each class is to be registered Common Stock Purchase New York Stock Exchange "
            "Rights Securities to be registered pursuant to Section 12(g) of the Act: NONE")
    assert V.parse_8a12b(T0, text).kind == "NONE"


def test_8a12b_interleaved_header_labels_are_removed():
    text = ("Securities to be registered pursuant to Section 12(b) of the Act: Title Of Each Class Name Of Each Exchange "
            "On To Be So Registered Which Each Class Is To Be Registered Common Stock New York Stock Exchange "
            "Securities to be registered pursuant to Section 12(g) of the Act: None")
    ev = V.parse_8a12b(T0, text)
    assert (ev.kind, ev.exchanges) == ("REG", frozenset({"NYSE"}))


def test_8a12b_with_only_a_12g_table_is_not_a_listing():
    text = "Securities to be registered pursuant to Section 12(g) of the Act: Preferred Share Purchase Rights"
    assert V.parse_8a12b(T0, text).kind == "NONE"


def test_8a12b_without_a_readable_table_breaks_the_state():
    assert V.parse_8a12b(T0, "FORM 8-A, nothing else").kind == "BREAK"
    text = "Securities to be registered pursuant to Section 12(b) of the Act: Common Stock Item 1. Description"
    assert V.parse_8a12b(T0, text).kind == "BREAK"  # no exchange named


# ---------------------------------------------------------------------------------------------- Form 25

_25NSE = ("<?xml version=\"1.0\"?><notificationOfRemoval><exchange><cik>0001354457</cik><entityName>{x}</entityName>"
          "</exchange><issuer><cik>0000000001</cik><entityName>ACME</entityName></issuer><descriptionClassSecurity>{c}"
          "</descriptionClassSecurity></notificationOfRemoval>")


def test_25nse_common_is_a_removal_from_that_exchange():
    ev = V.parse_form25(T0, _25NSE.format(x="Nasdaq Stock Market LLC", c="Common Stock"))
    assert (ev.kind, ev.exchanges) == ("REM", frozenset({"Nasdaq"}))


def test_25nse_for_notes_or_rights_is_not_about_common():
    assert V.parse_form25(T0, _25NSE.format(x="New York Stock Exchange", c="Notes due 2026")).kind == "NONE"
    assert V.parse_form25(T0, _25NSE.format(x="New York Stock Exchange", c="Common Stock Purchase Rights")).kind == "NONE"


def test_issuer_form25_page_is_read_from_its_labels():
    page = ("FORM 25 NOTIFICATION OF REMOVAL FROM LISTING AND/OR REGISTRATION UNDER SECTION 12(b) Commission File "
            "Number 001-07882 ACME, INC. New York Stock Exchange (Exact name of Issuer as specified in its charter, and "
            "name of Exchange where security is listed and/or registered) One Acme Place (Address, including zip code, "
            "and telephone number, including area code, of Issuer's principal executive offices) Common Stock $0.01 "
            "par value (Description of class of securities) Please place an X in the box")
    ev = V.parse_form25(T0, page)
    assert (ev.kind, ev.exchanges) == ("REM", frozenset({"NYSE"}))


def test_issuer_form25_without_a_class_label_reads_the_class_before_the_rule_boxes():
    page = ("FORM 25 Commission File Number: 1-4224 ACME, Inc. The NEW YORK STOCK EXCHANGE (Exact name of Issuer as "
            "specified in its charter, and name of Exchange where security is listed and/or registered) 2211 Main St "
            "(Address, including zip code, and telephone number, including area code, of Issuer's principal executive "
            "offices) Common stock, par value $1.00 per share Please place an X in the box")
    ev = V.parse_form25(T0, page)
    assert (ev.kind, ev.exchanges) == ("REM", frozenset({"NYSE"}))


def test_form25_without_an_exchange_breaks_the_state():
    page = ("FORM 25 Commission File Number 0-13976 Acme, Inc. (Exact name of Issuer as specified in its charter, and "
            "name of Exchange where security is listed and/or registered) Common Stock (Description of class of "
            "securities)")
    assert V.parse_form25(T0, page).kind == "BREAK"


# ---------------------------------------------------------------------------------------------- 8-K cover

_COVER = ("Securities registered pursuant to Section 12(b) of the Act: Title of each class Trading Symbol(s) Name of "
          "each exchange on which registered {rows} Indicate by check mark whether the registrant is an emerging growth "
          "company")


def test_cover_names_the_exchanges_of_the_common_rows():
    ev = V.parse_8k_cover(T0, _COVER.format(rows="Common Stock, $0.01 par value ACME New York Stock Exchange "
                                                 "5.875% Notes due 2033 ACME33 New York Stock Exchange"))
    assert (ev.kind, ev.exchanges) == ("COVER", frozenset({"NYSE"}))


@pytest.mark.parametrize("rows", ["None N/A N/A", "None", "Not applicable"])
def test_cover_none_says_no_common_class_on_an_exchange(rows):
    ev = V.parse_8k_cover(T0, _COVER.format(rows=rows))
    assert (ev.kind, ev.exchanges) == ("COVER", frozenset())


def test_cover_variant_registered_or_to_be_registered_none():
    text = ("Securities registered or to be registered pursuant to Section 12(b) of the Act: None Check the appropriate "
            "box below")
    assert (V.parse_8k_cover(T0, text).kind, V.parse_8k_cover(T0, text).exchanges) == ("COVER", frozenset())


def test_cover_naming_an_otc_venue_is_not_an_exchange_listing():
    for venue in ("OTC Pink Market", "OTC Bulletin Board", "OTCQX"):
        ev = V.parse_8k_cover(T0, _COVER.format(rows=f"Common Stock, par value $0.01 per share ACETQ {venue}"))
        assert (ev.kind, ev.exchanges) == ("COVER", frozenset()), venue


def test_an_8k_without_a_12b_table_says_nothing():
    assert V.parse_8k_cover(T0, "FORM 8-K CURRENT REPORT Item 2.02 Results of Operations").kind == "NONE"


# ---------------------------------------------------------------------------------------------- the rule

W = at(0)  # window start
A = at(90)  # the event's acceptance


def ev(days: float, kind: str, *ex: str) -> V.Evidence:
    return V.Evidence(at(days), kind, frozenset(ex))


def test_no_evidence_is_unknown_never_listed():
    d = V.venue_status([], W, A)
    assert (d.status, d.reason) == (V.UNKNOWN, "no listing evidence before the window")


def test_a_registration_before_the_window_lists_the_company():
    d = V.venue_status([ev(-400, "REG", "NYSE")], W, A)
    assert (d.status, d.basis) == (V.LISTED, "REG")


def test_a_cover_before_the_window_lists_or_unlists():
    assert V.venue_status([ev(-30, "COVER", "Nasdaq")], W, A).basis == "COVER"
    assert V.venue_status([ev(-30, "COVER")], W, A).status == V.NOT_LISTED


def test_a_removal_inside_the_window_refuses_the_event():
    d = V.venue_status([ev(-400, "REG", "Nasdaq"), ev(40, "REM", "Nasdaq")], W, A)
    assert d.status == V.NOT_LISTED and d.reason.startswith("REM inside the window")


def test_a_removal_on_the_first_window_day_counts_as_inside_the_window():
    assert V.venue_status([ev(-400, "REG", "Nasdaq"), ev(0, "REM", "Nasdaq")], W, A).status == V.NOT_LISTED


def test_filings_accepted_at_or_after_the_acceptance_are_never_read():
    reg = ev(-400, "REG", "Nasdaq")
    assert V.venue_status([reg, ev(90, "REM", "Nasdaq"), ev(120, "REM", "Nasdaq")], W, A).status == V.LISTED
    # and a later cover cannot list an earlier event (no future-informed selection)
    assert V.venue_status([ev(91, "COVER", "NYSE")], W, A).status == V.UNKNOWN


def test_an_exchange_transfer_stays_listed():
    evs = [ev(-400, "REG", "Nasdaq"), ev(20, "REG", "NYSE"), ev(25, "REM", "Nasdaq")]
    assert V.venue_status(evs, W, A).status == V.LISTED


def test_a_removal_from_an_exchange_the_rule_did_not_know_makes_the_state_unknown():
    assert V.venue_status([ev(-400, "REG", "NYSE"), ev(-10, "REM", "Nasdaq")], W, A).status == V.UNKNOWN
    assert V.venue_status([ev(-10, "REM", "Nasdaq")], W, A).status == V.UNKNOWN


def test_a_break_makes_the_state_unknown_until_new_listing_evidence():
    evs = [ev(-400, "REG", "NYSE"), ev(-200, "BREAK")]
    assert V.venue_status(evs, W, A).status == V.UNKNOWN
    assert V.venue_status(evs + [ev(-100, "COVER", "NYSE")], W, A).status == V.LISTED
    assert V.venue_status([ev(-400, "REG", "NYSE"), ev(30, "BREAK")], W, A).status == V.UNKNOWN


def test_none_evidence_changes_nothing():
    assert V.venue_status([ev(-400, "REG", "NYSE"), ev(10, "NONE")], W, A).status == V.LISTED


def test_a_cover_listing_otc_only_inside_the_window_refuses():
    assert V.venue_status([ev(-400, "REG", "NYSE"), ev(10, "COVER")], W, A).status == V.NOT_LISTED


def test_times_must_be_aware_and_ordered():
    with pytest.raises(ValueError):
        V.venue_status([], datetime(2015, 1, 1), A)
    with pytest.raises(ValueError):
        V.venue_status([], A + timedelta(days=1), A)


# ---------------------------------------------------------------------------------------------- what is read


def _row(form: str, day: str, acc: str) -> dict:
    return {"form": form, "filing_date": day, "accepted": f"{day}T15:00:00.000Z", "accession": acc}


def test_one_cover_per_stretch_between_listing_filings_from_2019_05_02():
    rows = [_row("8-K", "2019-04-30", "a"), _row("8-K", "2019-05-02", "b"), _row("8-K", "2019-08-01", "c"),
            _row("25-NSE", "2020-01-10", "d"), _row("8-K", "2020-02-01", "e"), _row("8-K", "2020-03-01", "f"),
            _row("8-A12B", "2021-01-04", "g"), _row("8-K", "2021-02-01", "h")]
    assert [r["accession"] for r in V.cover_candidates(rows)] == ["b", "e", "h"]


def test_document_url():
    base = "https://www.sec.gov/Archives/edgar/data/1166691/000135445726000874"
    assert V.document_url("0001166691", "0001354457-26-000874", "xslF25X02/primary_doc.xml") == f"{base}/primary_doc.xml"
    assert V.document_url("0001166691", "0001354457-26-000874", "") == f"{base}/0001354457-26-000874.txt"
    assert V.document_url("0001166691", "9999999997-03-003913", "9999999997-03-003913.paper") is None


# ---------------------------------------------------------------------- status at an instant (G3 ruling A, kind b)


def test_status_at_needs_a_filing_to_prove_not_listed():
    assert V.status_at([], A) == (V.UNKNOWN, "")
    assert V.status_at([ev(10, "NONE")], A) == (V.UNKNOWN, "")
    assert V.status_at([ev(10, "REG", "NYSE"), ev(50, "REM", "NYSE")], A) == (V.NOT_LISTED, "REM")
    assert V.status_at([ev(10, "COVER")], A) == (V.NOT_LISTED, "COVER")


def test_status_at_reads_only_filings_before_the_instant():
    evs = [ev(10, "REG", "Nasdaq"), ev(90, "REM", "Nasdaq"), ev(120, "COVER")]
    assert V.status_at(evs, A) == (V.LISTED, "REG")
    assert V.status_at(evs, at(91)) == (V.NOT_LISTED, "REM")


def test_status_at_a_removal_of_an_unknown_listing_is_unknown_not_unlisted():
    assert V.status_at([ev(10, "REM", "NYSE")], A) == (V.UNKNOWN, "REM")
    assert V.status_at([ev(10, "REG", "NYSE"), ev(20, "BREAK")], A) == (V.UNKNOWN, "BREAK")


def test_evidence_json_round_trip_and_refusals():
    e = V.Evidence(datetime(2015, 3, 2, 21, 5, 7, tzinfo=UTC), "REG", frozenset({"NYSE", "Nasdaq"}), "x")
    assert V.evidence_to_json(e) == {"accepted": "2015-03-02T21:05:07Z", "kind": "REG",
                                     "exchanges": ["NYSE", "Nasdaq"], "reason": "x", "form": "", "accession": ""}
    assert V.evidence_from_json(V.evidence_to_json(e)) == e
    with pytest.raises(ValueError):
        V.evidence_from_json({"accepted": "2015-03-02T21:05:07Z", "kind": "LISTED"})
    with pytest.raises(ValueError):
        V.evidence_from_json({"accepted": "2015-03-02", "kind": "REG"})


# ------------------------------------------------- defects found by the hand-checked audit sample (2026-12-12)

_8A_PLAIN = ("FORM 8-A FOR REGISTRATION OF CERTAIN CLASSES OF SECURITIES PURSUANT TO SECTION 12(b) OR (g) ACME, INC. "
             "(Exact name of registrant) (Address of principal executive offices) {head} Title of each class to be so "
             "registered Name of each exchange on which each class is to be registered {rows} If this form relates to "
             "the registration of a class of securities pursuant to Section 12(b) of the Exchange Act")


@pytest.mark.parametrize("head", ["Securities registered pursuant to Section 12(b) of the Act:",
                                  "Securities to be registered under Section 12(b) of the Act:", ""])
def test_8a12b_heading_variants_and_a_table_with_no_heading(head):
    ev = V.parse_8a12b(T0, _8A_PLAIN.format(head=head, rows="Common Stock, $.01 Par Value New York Stock Exchange"))
    assert (ev.kind, ev.exchanges) == ("REG", frozenset({"NYSE"}))


def test_8a12b_debt_or_preferred_under_a_heading_variant_is_not_a_break():
    ev = V.parse_8a12b(T0, _8A_PLAIN.format(head="Securities registered pursuant to Section 12(b) of the Act:",
                                            rows="7.125% Series H Cumulative Redeemable Preferred Stock New York Stock Exchange"))
    assert ev.kind == "NONE"


def test_8a12b_rights_with_no_exchange_named_or_a_table_saying_none_is_not_a_break():
    page = ("Securities to be registered pursuant to Section 12(b) of the Act: {x} If this form relates to the "
            "registration of a class of securities pursuant to Section 12(b)")
    assert V.parse_8a12b(T0, page.format(x="Preferred Share Purchase Rights")).kind == "NONE"
    assert V.parse_8a12b(T0, page.format(x="None")).kind == "NONE"


def test_form25_description_listing_several_classes_removes_the_common():
    page = ("NOTIFICATION OF REMOVAL FROM LISTING Commission File Number 001-39204 ACME, INC. New York Stock Exchange "
            "(Exact name of Issuer as specified in its charter, and name of Exchange where security is listed and/or "
            "registered) (Address, including zip code, and telephone number, including area code, of Issuer's principal "
            "executive offices) {c} (Description of class of securities) Please place an X in the box")
    for c in ("Common Stock, $0.0001 par value Warrants to purchase common stock",
              "Units, each consisting of one share of Class A Common Stock and one redeemable warrant Class A Common "
              "Stock, par value $0.0001 per share Redeemable warrants, each exercisable for one share of Class A Common Stock",
              "Common Stock, $0.0001 par value per share; Warrants, exercisable for Common Stock; and Units"):
        ev = V.parse_form25(T0, page.format(c=c))
        assert (ev.kind, ev.exchanges) == ("REM", frozenset({"NYSE"})), c
    assert V.parse_form25(T0, page.format(c="Warrants, each to purchase one share of common stock")).kind == "NONE"
    ev = V.parse_form25(T0, _25NSE.format(x="Nasdaq Stock Market LLC", c="Common Stock, Depositary Shares"))
    assert ev.kind == "REM"


def test_form25_with_a_registrant_label_is_read():
    page = ("NOTIFICATION OF REMOVAL FROM LISTING Commission File Number: 000-51904 HOME CO. The NASDAQ Global Select "
            "Market (Exact name of registrant as specified in its charter, and name of Exchange where security is "
            "listed) (Address of Issuer's principal executive offices) Common Stock, par value $0.01 per share "
            "(Description of class of securities) Please place an X")
    assert V.parse_form25(T0, page).exchanges == frozenset({"Nasdaq"})


@pytest.mark.parametrize("title, expect", [
    ("Common Stock Purchase Rights", False), ("Warrants to purchase common stock", False),
    ("Shares of common stock", True), ("Series A Common Stock & Series B Common Stock", True),
    ("Depositary Shares each representing one ordinary share", False),
    ("Units, each consisting of one share of common stock and one warrant Common Stock, par value", True)])
def test_names_common_class(title, expect):
    assert V.names_common_class(title) is expect


def test_cover_laid_out_by_column_is_unreadable_not_unlisted():
    ev = V.parse_8k_cover(T0, _COVER.format(rows="Common Stock, without par value Series A Preferred Stock, without "
                                                 "par value MBIN MBINP NASDAQ NASDAQ"))
    assert ev.kind == "NONE"


def test_cover_row_with_no_exchange_after_the_common_row_is_not_a_wrapped_title():
    ev = V.parse_8k_cover(T0, _COVER.format(rows="Units, each consisting of one share of Class A Common Stock and "
                                                 "one-third of one Redeemable Warrant ACII.U The New York Stock Exchange "
                                                 "Class A Common Stock, par value $0.0001 per share ACII The New York Stock "
                                                 "Exchange Warrants, each exercisable for one share of Class A Common "
                                                 "Stock for $11.50 per share NONE"))
    assert (ev.kind, ev.exchanges) == ("COVER", frozenset({"NYSE"}))


def test_cover_none_under_label_variants():
    page = ("Securities registered pursuant to Section 12(b) of the Securities Exchange Act of 1934: Title of each class "
            "Ticker symbol(s) Name of each exchange on which registered {x} Indicate by check mark")
    for x in ("None None None", "N/A N/A N/A"):
        assert V.parse_8k_cover(T0, page.format(x=x)).reason == "8-K: cover says none", x


def test_other_names_for_common_equity_and_hyphenated_exchange_names():
    for c in ("Registered Shares", "Restricted voting shares, par value $0.001", "Subordinate Voting Shares"):
        assert V.classify_title(c) is True, c
        assert V.parse_form25(T0, _25NSE.format(x="New York Stock Exchange LLC", c=c)).kind == "REM", c
    assert [n for _, _, n in V.exchanges_in("TOFUTTI BRANDS INC., NYSE-MKT")] == ["NYSE American"]


def test_form25_for_another_class_is_not_a_break_even_without_a_readable_exchange():
    page = ("NOTIFICATION OF REMOVAL Commission File Number: 001-13610 ACME TRUST (Exact name of Issuer as specified "
            "in its charter, and name of Exchange where security is listed) (Address of Issuer's principal executive "
            "offices) Series L Preferred Stock, $0.001 par value (Description of class of securities) Please place")
    assert V.parse_form25(T0, page).kind == "NONE"


# ------------------------------------------------- review of #1671: proof of "not listed" and the label fix

def test_form25_class_written_after_its_label_is_read():
    page = ("NOTIFICATION OF REMOVAL Commission File Number 001-16197 ACME FINANCIAL CORP (Exact Name of Registrant as "
            "Specified in Charter) THE AMERICAN STOCK EXCHANGE (Name of Exchange Where Security is Listed and/or "
            "Registered) 158 Route 206 (Address, including zip code, and telephone number, including area code, of "
            "Issuer's Principal Executive Offices) Description of class of securities: Common Stock, no par value "
            "Explanatory Note: This document supersedes the Form 25 filed in error. Please place an X in the box")
    ev = V.parse_form25(T0, page)
    assert (ev.kind, ev.exchanges) == ("REM", frozenset({"NYSE American"}))


def test_cover_reasons_separate_proof_from_a_misread():
    none = V.parse_8k_cover(T0, _COVER.format(rows="None"))
    otc = V.parse_8k_cover(T0, _COVER.format(rows="Common Stock ACME OTC Markets"))
    misread = V.parse_8k_cover(T0, _COVER.format(rows="Common Stock and associated Preferred Stock Purchase Rights ACME "
                                                      "New York Stock Exchange"))
    assert (none.kind, none.reason) == ("COVER", V.COVER_NONE)
    assert (otc.kind, otc.reason) == ("COVER", V.COVER_OTC_ONLY)
    assert misread.kind == "COVER" and misread.reason not in V.PROOF_REASONS and not misread.exchanges
    # once a misread too (the review of #1674): a trust's shares of beneficial interest are its common equity
    trust = V.parse_8k_cover(T0, _COVER.format(rows="Shares of Beneficial Interest ACME New York Stock Exchange"))
    assert (trust.kind, trust.exchanges) == ("COVER", frozenset({"NYSE"}))


def _at(day: str) -> datetime:
    return datetime.fromisoformat(day).replace(hour=16, tzinfo=timezone.utc)


def test_proof_not_listed_needs_a_cover_saying_none_or_otc_as_the_last_state_moving_filing():
    reg = V.Evidence(_at("2010-01-04"), "REG", frozenset({"NYSE"}))
    rem = V.Evidence(_at("2015-01-05"), "REM", frozenset({"NYSE"}))
    none = V.Evidence(_at("2019-06-03"), "COVER", frozenset(), V.COVER_NONE)
    misread = V.Evidence(_at("2019-06-03"), "COVER", frozenset(), "8-K: no class read as common")
    late_reg = V.Evidence(_at("2020-01-06"), "REG", frozenset({"Nasdaq"}))
    skip = V.Evidence(_at("2019-07-01"), "NONE", reason="8-K: no 12(b) cover table", form="8-K")
    assert V.status_at([reg, rem], _at("2016-01-04"))[0] == V.NOT_LISTED
    assert V.proof_not_listed([reg, rem], _at("2016-01-04")) is None          # emptied by a removal: not proof
    assert V.proof_not_listed([reg, rem, none, skip], _at("2019-08-01")) == V.COVER_NONE
    assert V.proof_not_listed([reg, rem, none], _at("2019-06-03")) is None    # accepted at the instant: not before
    assert V.proof_not_listed([reg, misread], _at("2019-08-01")) is None
    assert V.proof_not_listed([none, late_reg], _at("2020-02-03")) is None    # a later registration wins
    assert V.proof_not_listed([], _at("2020-02-03")) is None


def test_a_transfer_with_the_form_25_first_is_refused_in_between_not_listed():
    reg = V.Evidence(_at("2010-01-04"), "REG", frozenset({"NYSE"}))
    rem = V.Evidence(_at("2016-06-10"), "REM", frozenset({"NYSE"}))
    new = V.Evidence(_at("2016-06-20"), "REG", frozenset({"Nasdaq"}))
    assert V.status_at([reg, rem, new], _at("2016-06-15"))[0] == V.NOT_LISTED
    assert V.status_at([reg, rem, new], _at("2016-06-21"))[0] == V.LISTED
    assert V.proof_not_listed([reg, rem, new], _at("2016-06-15")) is None


# ------------------------------------------------- second review of #1671: what may follow a proving cover

def test_any_listing_filing_after_a_proving_cover_voids_the_proof_whatever_it_was_read_as():
    none = V.Evidence(_at("2019-06-03"), "COVER", frozenset(), V.COVER_NONE, form="8-K")
    uplist = V.Evidence(_at("2020-03-02"), "NONE", reason="8-A12B: no common class on an exchange", form="8-A12B")
    rem25 = V.Evidence(_at("2020-03-02"), "NONE", reason="Form 25: not a common class", form="25-NSE")
    no_table = V.Evidence(_at("2020-03-02"), "NONE", reason="8-K: no 12(b) cover table", form="8-K")
    formless = V.Evidence(_at("2020-03-02"), "NONE", reason="?")
    assert V.proof_not_listed([none], _at("2023-01-03")) == V.COVER_NONE
    assert V.proof_not_listed([none, no_table], _at("2023-01-03")) == V.COVER_NONE
    for later in (uplist, rem25, formless):
        assert V.proof_not_listed([none, later], _at("2023-01-03")) is None, later.reason
        assert V.proof_not_listed([none, later], _at("2020-03-02")) == V.COVER_NONE  # not yet accepted at the event


def test_an_empty_cover_table_reads_as_not_listed_but_proves_nothing():
    for rows in ("", " - ", "* *"):
        ev = V.parse_8k_cover(T0, _COVER.format(rows=rows))
        assert (ev.kind, ev.exchanges, ev.reason) == ("COVER", frozenset(), V.COVER_EMPTY), rows
        assert ev.reason not in V.PROOF_REASONS
    bare = ("Securities registered pursuant to Section 12(b) of the Act: Indicate by check mark whether the registrant "
            "is an emerging growth company")
    assert V.parse_8k_cover(T0, bare).reason == V.COVER_EMPTY
    for rows in ("None", "N/A N/A N/A", "Not applicable"):
        assert V.parse_8k_cover(T0, _COVER.format(rows=rows)).reason == V.COVER_NONE, rows


def test_evidence_json_keeps_form_and_accession():
    ev = V.Evidence(_at("2019-06-03"), "COVER", frozenset(), V.COVER_NONE, form="8-K", accession="0000000001-19-000001")
    assert V.evidence_from_json(V.evidence_to_json(ev)) == ev


# ------------------------------------------------- third review of #1671: a stale cover after a registration

def _e(day: str, kind: str, *ex: str, form: str, reason: str = "", acc: str = "") -> V.Evidence:
    return V.Evidence(_at(day), kind, frozenset(ex), reason, form=form, accession=acc or f"{form}-{day}")


def test_a_none_cover_after_an_open_8a12b_is_not_proof():
    reg = _e("2021-01-25", "REG", "Nasdaq", form="8-A12B")
    stale = _e("2021-01-28", "COVER", reason=V.COVER_NONE, form="8-K")
    assert V.status_at([reg, stale], _at("2023-01-03"))[0] == V.NOT_LISTED  # the conservative G15 read stays
    assert V.proof_not_listed([reg, stale], _at("2023-01-03")) is None
    assert V.open_registrations([reg], _at("2021-01-26")) == ["8-A12B-2021-01-25"]
    # closed by its exchange's removal, the cover proves again
    rem = _e("2022-03-01", "REM", "Nasdaq", form="25-NSE")
    late = _e("2022-06-01", "COVER", reason=V.COVER_NONE, form="8-K")
    assert V.proof_not_listed([reg, rem, late], _at("2023-01-03")) == V.COVER_NONE


def test_a_listed_state_before_the_cover_is_not_proof_and_a_removal_elsewhere_does_not_close_it():
    # REG A, REM B, then a None cover (a shape found in the receipt): A's registration is still open
    evs = [_e("2010-01-04", "REG", "NYSE", form="8-A12B"), _e("2015-01-05", "REM", "Nasdaq", form="25-NSE"),
           _e("2020-01-06", "COVER", reason=V.COVER_NONE, form="8-K")]
    assert V.proof_not_listed(evs, _at("2021-01-04")) is None
    # a cover naming an exchange, then a None cover: the state before it is LISTED
    evs = [_e("2019-06-03", "COVER", "NYSE", form="8-K"), _e("2019-09-03", "COVER", reason=V.COVER_NONE, form="8-K")]
    assert V.proof_not_listed(evs, _at("2021-01-04")) is None


def test_an_8a12b_read_any_other_way_stays_open_until_any_removal_or_a_15_12b():
    misread = _e("2018-01-04", "NONE", reason="8-A12B: no common class on an exchange", form="8-A12B")
    cover = _e("2020-01-06", "COVER", reason=V.COVER_OTC_ONLY, form="8-K")
    assert V.proof_not_listed([misread, cover], _at("2021-01-04")) is None
    rem = _e("2019-01-04", "REM", "NYSE American", form="25-NSE")
    assert V.proof_not_listed([misread, rem, cover], _at("2021-01-04")) == V.COVER_OTC_ONLY
    dereg = _e("2019-01-04", "BREAK", form="15-12B")
    assert V.proof_not_listed([misread, dereg, cover], _at("2021-01-04")) == V.COVER_OTC_ONLY
    # a REG with no form still opens a registration
    formless = V.Evidence(_at("2018-01-04"), "REG", frozenset({"NYSE"}))
    assert V.proof_not_listed([formless, cover], _at("2021-01-04")) is None


# ------------------------------------------------- fourth review of #1671: other registrations, effective dates

def test_a_form_10_or_8k12b_registration_keeps_a_later_none_cover_from_proving():
    cover = _e("2025-02-03", "COVER", reason=V.COVER_NONE, form="8-K")
    for form in ("10-12B", "10-12B/A", "8-K12B", "8-K12B/A"):
        reg = _e("2024-12-02", "BREAK", form=form)
        assert V.proof_not_listed([reg, cover], _at("2025-06-02")) is None, form
        assert V.open_registrations([reg], _at("2025-02-03")) == [f"{form}-2024-12-02"]
        rem = _e("2025-01-06", "REM", "Nasdaq", form="25-NSE")  # any removal closes a registration of unknown venue
        assert V.proof_not_listed([reg, rem, cover], _at("2025-06-02")) == V.COVER_NONE, form


def test_a_removal_counts_from_ten_days_after_filing_and_a_deregistration_from_ninety():
    reg = _e("2015-01-05", "REG", "NYSE", form="8-A12B")
    rem = _e("2020-01-06", "REM", "NYSE", form="25-NSE")
    inside, after = (_e(d, "COVER", reason=V.COVER_NONE, form="8-K") for d in ("2020-01-14", "2020-01-17"))
    assert V.proof_not_listed([reg, rem, inside], _at("2021-01-04")) is None
    assert V.proof_not_listed([reg, rem, after], _at("2021-01-04")) == V.COVER_NONE
    dereg = _e("2020-01-06", "BREAK", form="15-12B")
    soon, late = (_e(d, "COVER", reason=V.COVER_OTC_ONLY, form="8-K") for d in ("2020-03-02", "2020-04-06"))
    assert V.proof_not_listed([reg, dereg, soon], _at("2021-01-04")) is None
    assert V.proof_not_listed([reg, dereg, late], _at("2021-01-04")) == V.COVER_OTC_ONLY


# ------------------------------------------------- fifth review of #1671: a delisting footnote is not a listing

_CHK = ("Common stock, par value $0.01 per share CHKAQ* N/A* * On July 20, 2020, the New York Stock Exchange (“NYSE”) "
        "filed a Form 25 with the Securities and Exchange Commission to delist the Company’s common stock from NYSE.")
_INTQ = ("Common Shares, nominal value $0.01 per share INTEQ (1) OTC Pink Marketplace (1) (1) On May 20, 2020, the New "
         "York Stock Exchange filed a Form 25 to delist the common stock from the New York Stock Exchange. The Common "
         "Stock began trading on the OTC Pink Marketplace on May 19, 2020.")


def test_a_cover_whose_footnote_speaks_of_a_delisting_is_not_a_listing():
    for rows in (_CHK, _INTQ):
        ev = V.parse_8k_cover(T0, _COVER.format(rows=rows))
        assert (ev.kind, ev.exchanges, ev.reason) == ("BREAK", frozenset(), V.COVER_DELISTING), rows[:20]
    plain = V.parse_8k_cover(T0, _COVER.format(rows="Common Stock CHK New York Stock Exchange"))
    assert (plain.kind, plain.exchanges) == ("COVER", frozenset({"NYSE"}))


def test_a_cover_may_not_relist_an_exchange_a_removal_dropped_without_a_new_registration():
    reg = _e("2010-01-04", "REG", "NYSE", form="8-A12B")
    rem = _e("2020-07-20", "REM", "NYSE", form="25-NSE")
    relist = _e("2020-09-15", "COVER", "NYSE", form="8-K")
    assert V.status_at([reg, rem, relist], _at("2021-01-04"))[0] == V.UNKNOWN
    w, a = _at("2020-10-01"), _at("2021-01-04")
    assert V.venue_status([reg, rem, relist], w, a).status == V.UNKNOWN
    # a new 8-A12B on that exchange re-lists it, and a cover naming another exchange is read as usual
    again = _e("2020-08-03", "REG", "NYSE", form="8-A12B")
    assert V.status_at([reg, rem, again, relist], _at("2021-01-04"))[0] == V.LISTED
    moved = _e("2020-09-15", "COVER", "Nasdaq", form="8-K")
    assert V.status_at([reg, rem, moved], _at("2021-01-04"))[0] == V.LISTED


def test_a_none_cover_within_ten_days_of_a_removal_of_a_cover_known_listing_is_not_proof():
    listed = _e("2019-06-03", "COVER", "NYSE", form="8-K")
    rem = _e("2020-01-06", "REM", "NYSE", form="25-NSE")
    inside = _e("2020-01-14", "COVER", reason=V.COVER_NONE, form="8-K")
    after = _e("2020-01-17", "COVER", reason=V.COVER_NONE, form="8-K")
    assert V.proof_not_listed([listed, rem, inside], _at("2021-01-04")) is None
    assert V.proof_not_listed([listed, rem, after], _at("2021-01-04")) == V.COVER_NONE


# ------------------------------------------------- the 10-K cover, a fourth source (operator, 2026-12-11)

_K = ("FORM 10-K ANNUAL REPORT PURSUANT TO SECTION 13 OR 15(d) For the fiscal year ended December 31, 2013 ACME CORP "
      "Securities registered pursuant to Section 12(b) of the Act: {rows} Securities registered pursuant to Section "
      "12(g) of the Act: None Indicate by check mark if the registrant is a well-known seasoned issuer")


def test_one_annual_cover_per_stretch_from_2010_and_never_an_amendment():
    rows = [_row("10-K", "2009-03-02", "a"), _row("10-K", "2010-03-01", "b"), _row("10-K/A", "2010-04-30", "c"),
            _row("10-K", "2011-03-01", "d"), _row("25-NSE", "2012-01-10", "e"), _row("10-K/A", "2012-03-01", "f"),
            _row("10-KT", "2012-06-01", "g"), _row("8-K", "2019-06-03", "h"), _row("10-K", "2020-03-02", "i")]
    assert [r["accession"] for r in V.cover_candidates(rows)] == ["b", "g", "h"]


def test_a_10k_cover_sets_the_state_like_an_8k_cover_but_never_proves():
    listed = V.parse_10k_cover(T0, _K.format(rows="Title of each class Name of each exchange on which registered "
                                                   "Common Stock, $.01 par value New York Stock Exchange"))
    assert (listed.kind, listed.exchanges) == ("COVER", frozenset({"NYSE"}))
    none = V.parse_10k_cover(T0, _K.format(rows="None"))
    assert (none.kind, none.exchanges, none.reason) == ("COVER", frozenset(), "10-K: cover says none")
    otc = V.parse_10k_cover(T0, _K.format(rows="Common Stock OTC Bulletin Board"))
    assert (otc.kind, otc.reason) == ("COVER", "10-K: common class on an OTC venue only")
    for ev in (none, otc):
        assert ev.reason not in V.PROOF_REASONS
        assert V.proof_not_listed([dataclasses.replace(ev, form="10-K")], T0 + timedelta(days=30)) is None
    assert V.parse_10k_cover(T0, "ANNUAL REPORT no cover table here").reason == "10-K: no 12(b) cover table"


def test_a_10k_cover_moves_the_state_and_a_later_filing_overrides_it():
    k_nyse = V.Evidence(_at("2012-03-01"), "COVER", frozenset({"NYSE"}), form="10-K", accession="k")
    assert V.status_at([k_nyse], _at("2013-01-02"))[0] == V.LISTED
    rem = V.Evidence(_at("2014-05-01"), "REM", frozenset({"NYSE"}), form="25-NSE")
    assert V.status_at([k_nyse, rem], _at("2015-01-02"))[0] == V.NOT_LISTED
    # an older 10-K cover never overrides a later filing: the fold is in acceptance order
    k_otc = V.Evidence(_at("2011-03-01"), "COVER", frozenset(), "10-K: common class on an OTC venue only", form="10-K")
    assert V.status_at([k_nyse, k_otc], _at("2013-01-02"))[0] == V.LISTED
    # a 10-K naming an exchange a removal dropped cannot re-list it
    k_again = V.Evidence(_at("2015-03-02"), "COVER", frozenset({"NYSE"}), form="10-K")
    assert V.status_at([k_nyse, rem, k_again], _at("2016-01-04"))[0] == V.UNKNOWN


def test_a_10k_cover_after_a_proving_8k_cover_voids_the_proof_unless_it_says_the_same():
    p = _e("2019-06-03", "COVER", reason=V.COVER_NONE, form="8-K")
    silent = dataclasses.replace(V.parse_10k_cover(_at("2020-03-02"), "ANNUAL REPORT no cover table here"), form="10-K")
    empty = V.Evidence(_at("2020-03-02"), "COVER", frozenset(), "10-K: cover table empty", form="10-K")
    listed = V.Evidence(_at("2020-03-02"), "COVER", frozenset({"Nasdaq"}), form="10-K")
    for later in (silent, empty, listed):
        assert V.proof_not_listed([p, later], _at("2021-01-04")) is None, later.reason
    for reason in V.ANNUAL_AGREES:
        agrees = V.Evidence(_at("2020-03-02"), "COVER", frozenset(), reason, form="10-K")
        assert V.proof_not_listed([p, agrees], _at("2021-01-04")) == V.COVER_NONE
        assert V.proof_not_listed([agrees], _at("2021-01-04")) is None  # never proof by itself


def test_a_10k_cover_that_cannot_be_read_makes_the_state_unknown():
    reg = V.Evidence(_at("2012-01-03"), "REG", frozenset({"NYSE"}), form="8-A12B")
    for raw in ("ANNUAL REPORT no cover table here", _K.format(rows="Common Stock, $0.001 par value"),
                _K.format(rows="Nil Nil")):
        ev = dataclasses.replace(V.parse_10k_cover(_at("2013-03-01"), raw), form="10-K")
        assert ev.kind == "BREAK", raw
        assert V.status_at([reg, ev], _at("2013-06-03"))[0] == V.UNKNOWN
    # the 8-K reader keeps NONE: an 8-K cover that cannot be read leaves the state as it was
    assert V.parse_8k_cover(T0, "no cover here").kind == "NONE"


def test_a_10k_table_with_no_end_is_not_read():
    runaway = _K.format(rows="Common Stock AGNC The Nasdaq Global Select Market").replace(
        " Securities registered pursuant to Section 12(g) of the Act: None Indicate by check mark if the registrant is "
        "a well-known seasoned issuer", " " + "the Fed suspended the runoff of its portfolio " * 400)
    ev = V.parse_10k_cover(T0, runaway)
    assert (ev.kind, ev.reason) == ("BREAK", "10-K: cover table has no end")
    ended = runaway.replace("the Fed suspended", "The aggregate market value of the voting stock held by "
                            "non-affiliates. the Fed suspended", 1)
    assert V.parse_10k_cover(T0, ended).exchanges == frozenset({"Nasdaq"})


def test_an_otc_common_row_beside_an_exchange_row_is_a_break():
    ev = V.parse_8k_cover(T0, _COVER.format(rows="Common Stock LONE Nasdaq Global Select Market Common Stock LONEQ "
                                                  "OTC Pink"))
    assert (ev.kind, ev.reason) == ("BREAK", V.COVER_BOTH)
    ev = V.parse_8k_cover(T0, _COVER.format(rows="Common Stock LONE Nasdaq Global Select Market * The common stock "
                                                  "began trading on the Pink Open Market"))
    assert ev.kind == "BREAK"


def test_10k_heading_and_label_variants():
    under = ("Securities registered under Section 12(b) of the Exchange Act: Title of each class Name of each exchange on "
             "which registered Common Stock, par value $.025 New York Stock Exchange Securities registered under Section "
             "12(g) of the Exchange Act: None Indicate by check mark if the registrant is a well-known seasoned issuer")
    assert V.parse_10k_cover(T0, under).exchanges == frozenset({"NYSE"})
    lost_heading = ("telephone number 212-438-1000 Title of each class Name of exchange on which registered Common Stock "
                    "— $1 par value New York Stock Exchange Securities registered pursuant to Section 12(g) of the Act: "
                    "None Indicate by check mark if the Registrant is a well-known seasoned issuer")
    assert V.parse_10k_cover(T0, lost_heading).exchanges == frozenset({"NYSE"})
    later_table = ("FORM 10-K Indicate by check mark whether ... Title of each class Name of each exchange on which "
                   "registered Common Stock New York Stock Exchange")
    assert V.parse_10k_cover(T0, later_table).reason == "10-K: no 12(b) cover table"
    for rows in ("None ​", "(Title of each class) None", "Title of each share None None"):
        assert V.parse_10k_cover(T0, _K.format(rows=rows)).reason == "10-K: cover says none", rows
    # the 8-K reader is unchanged: no "under" heading, no zero-width clean-up
    assert V.parse_8k_cover(T0, under).reason == "8-K: no 12(b) cover table"


def test_10k_column_layout_or_sentence_with_one_exchange_reads_the_common_class_on_it():
    for rows in ("Common Stock, $1.00 Par Value Series B Participating Cumulative Preferred Stock Purchase Rights "
                 "New York Stock Exchange New York Stock Exchange",
                 "Each class is registered on the New York Stock Exchange: Common Stock ($.30 par value) Preferred Stock",
                 "Common Stock, par value $1-2/3 Warrants to purchase shares of Common Stock New York Stock Exchange "
                 "(NYSE) NYSE"):
        ev = V.parse_10k_cover(T0, _K.format(rows=rows))
        assert (ev.kind, ev.exchanges) == ("COVER", frozenset({"NYSE"})), rows
    # two venues, no common class, OTC, or a delisting: not read this way
    for rows in ("Common Stock Preferred Stock New York Stock Exchange NYSE American",
                 "7.75% Notes due 2030 New York Stock Exchange 6.10% Notes due 2044 New York Stock Exchange",
                 "Common Stock Warrants OTC Pink OTC Pink",
                 "Common Stock Warrants New York Stock Exchange (the NYSE suspended trading and filed a Form 25)"):
        ev = V.parse_10k_cover(T0, _K.format(rows=rows))
        assert not (ev.kind == "COVER" and ev.exchanges), rows
    # the 8-K reader keeps its own rule
    col = ("Common Stock, $1.00 Par Value Series B Participating Cumulative Preferred Stock Purchase Rights "
           "New York Stock Exchange New York Stock Exchange")
    assert V.parse_8k_cover(T0, _COVER.format(rows=col)).kind == "NONE"


def test_10k_table_ends_at_every_12g_heading_variant_and_drops_split_labels():
    for tail in ("Securities registered under Section 12(g) of the Act: Common Stock",
                 "Securities registered pursuant to 12(g) of the Act: Common Stock",
                 "Securities to be registered pursuant to Section 12(g) of the Act: Common Stock"):
        doc = ("Securities registered under Section 12(b) of the Exchange Act: None " + tail +
               " Indicate by check mark if the registrant is a well-known seasoned issuer")
        assert V.parse_10k_cover(T0, doc).reason == "10-K: cover says none", tail
    for rows in ("Title of each class – None Name of each exchange on which registered – Not applicable",
                 "Securities registered pursuant to Section 12(b) of the Act: Title of each class - Name of each exchange "
                 "on which registered None", "which registered None None"):
        assert V.parse_10k_cover(T0, _K.format(rows=rows)).reason == "10-K: cover says none", rows
    # common stock under 12(b) with no exchange named stays unreadable: the exchange is not known
    assert V.parse_10k_cover(T0, _K.format(rows="Common Stock, $0.001 par value")).kind == "BREAK"


def test_10k_one_exchange_rule_does_not_count_a_spac_class_included_in_the_units():
    spac = ("Units, each consisting of one Class A ordinary share and one-third of one redeemable warrant LHC.U New York "
            "Stock Exchange Class A ordinary shares included as part of the units LHC New York Stock Exchange Redeemable "
            "warrants included as part of the units LHCWS New York Stock Exchange")
    ev = V.parse_10k_cover(T0, _K.format(rows=spac))
    assert (ev.kind, ev.exchanges, ev.reason) == ("COVER", frozenset(), "10-K: no class read as common")
    assert V.parse_8k_cover(T0, _COVER.format(rows=spac)).exchanges == frozenset()  # as the 8-K reader reads it
    par = spac.replace("Class A ordinary shares included", "Class A ordinary shares, par value $0.0001 per share, included")
    assert V.parse_10k_cover(T0, _K.format(rows=par)).reason == "10-K: no class read as common"  # a decimal par value
    own_row = ("Units, each consisting of one share of Class A common stock and one-third of one warrant MBAC.U New York "
               "Stock Exchange Class A Common Stock, par value $0.0001 per share MBAC New York Stock Exchange")
    assert V.parse_10k_cover(T0, _K.format(rows=own_row)).exchanges == frozenset({"NYSE"})


# ---------------------------------------------------------------------------------------------- the review of #1674
# The G3 refusal receipt's sample of members refused as not listed (2012-2018) was nearly all listed companies. Two
# reader defects, measured on the pinned evidence: equity titles read as another class (a partnership's common units, a
# trust's shares of beneficial interest, a Swiss company's "Shares"), and the rest of an exchange's name ("LLC",
# ", Inc.") read as a row of its own. A 10-K whose 12(b) table says "None" while the common sits under 12(g) (Nasdaq
# companies that kept their pre-2006 cover) is read as written: the rule text makes such a cover not listed.


@pytest.mark.parametrize("title, expect", [
    ("Common Units representing limited partner interests", True),
    ("Common Units Representing Limited Partnership Interests", True),
    ("Class A Common Units", True),
    ("Common Limited Partner Units", True),
    ("Limited partner units representing limited partnership interests", True),
    ("Limited Partnership Units", True),
    ("Depositary Units Representing Limited Partner Interests", True),
    ("Depositary Units Representing Class A Limited Partners’ Interests", True),
    ("Common Units Representing Limited Partner Interests Evidenced by Depositary Receipts", True),
    ("units representing assignments of beneficial ownership of limited partnership interests", True),
    ("Shares representing limited liability company interests", True),
    ("Class A Shares Representing Limited Partner Interests", True),
    ("Limited Liability Company Interests of Acme Infrastructure Company LLC", True),
    ("Shares of Beneficial Interest, $3.00 Par Value", True),
    ("Units of Beneficial Interest", True),
    ("Trustees’ Certificates of Beneficial Interest", True),
    ("Shares, par value CHF 15.00 per share", True),
    ("Class A Shares", True),
    ("Listed Shares, No Par Value", True),
    ("Capital Stock, par value $.0375", True),
    ("Class A Stock, par value $1.00 per share", True),
    # still another class
    ("9.00% Series A Fixed-to-Floating Rate Cumulative Redeemable Perpetual Preferred Units", False),
    ("Preferred Units Representing Limited Partner Interests", False),
    ("Series ES operating partnership units", False),
    ("Units", False),
    ("Units, each consisting of one Class A ordinary share", False),
    ("Class A ordinary shares included as part of the units", False),
    ("American Depositary Shares, each representing one Ordinary Share", False),
    ("Depositary Receipts (Units)", False),
    ("Exchangeable Shares", False),
    ("Trust Preferred Shares", False),
    ("Preferred Capital Stock", False),
    ("Beneficial interests", False),
    # found by the hand check of the changed readings
    ("Subordinated Units representing limited partnership interests", False),
    ("$.01 par value per share, of First Trust CBOE S&P 500 VIX Tail Hedge Fund", False),
])
def test_classify_title_reads_other_names_of_common_equity(title, expect):
    assert V.classify_title(title) is expect


def test_names_common_class_reads_common_capital_stock_and_common_units():
    assert V.names_common_class("$0.625 Par Value Common Capital Stock Depositary Shares, each representing a 1/4,000th "
                                "interest in a share of Non-Cumulative Perpetual Preferred Stock, Series A")
    assert V.names_common_class("Common Units representing limited partner interests Senior Notes 7.25%, due 2012")
    assert not V.names_common_class("Preferred Units convertible into common units")


def test_partnership_units_are_registered_removed_and_listed_like_common_stock():
    mlp = "Common Units representing limited partner interests New York Stock Exchange"
    assert (V.parse_8a12b(T0, _8a(mlp)).kind, V.parse_8a12b(T0, _8a(mlp)).exchanges) == ("REG", frozenset({"NYSE"}))
    rem = V.parse_form25(T0, _25NSE.format(x="New York Stock Exchange LLC",
                                           c="Common Units representing limited partner interests"))
    assert (rem.kind, rem.exchanges) == ("REM", frozenset({"NYSE"}))
    for form in (V.parse_10k_cover, V.parse_8k_cover):
        page = _K.format(rows=mlp) if form is V.parse_10k_cover else _COVER.format(rows=mlp)
        assert (form(T0, page).kind, form(T0, page).exchanges) == ("COVER", frozenset({"NYSE"}))
    # with its notes laid out row by row, the common units are still the listed class
    rows = ("Common Units representing limited partnership interests New York Stock Exchange Senior Notes 7.25%, due "
            "February 15, 2012 New York Stock Exchange")
    assert V.parse_10k_cover(T0, _K.format(rows=rows)).exchanges == frozenset({"NYSE"})
    # one class on two exchanges is not a table laid out by column
    two = V.parse_8k_cover(T0, _COVER.format(rows="Common Units ACME New York Stock Exchange NYSE Chicago"))
    assert (two.kind, two.exchanges) == ("COVER", frozenset({"NYSE", "NYSE Chicago"}))


def test_partnership_units_over_the_counter_only_read_as_the_8k_proof_reading():
    ev = V.parse_8k_cover(T0, _COVER.format(rows="Common Units ACME OTC Pink 7.875% Series A Cumulative Redeemable "
                                                 "Perpetual Preferred Units ACMEP OTC Pink"))
    assert (ev.kind, ev.exchanges, ev.reason) == ("COVER", frozenset(), V.COVER_OTC_ONLY)


def test_the_rest_of_an_exchange_name_is_not_a_row_of_its_own():
    # FHN's 2013 10-K: two titles, then the same exchange twice, each "New York Stock Exchange, Inc."
    fhn = ("$0.625 Par Value Common Capital Stock Depositary Shares, each representing a 1/4,000 th interest in a share "
           "of Non-Cumulative Perpetual Preferred Stock, Series A New York Stock Exchange, Inc. New York Stock Exchange, "
           "Inc.")
    ev = V.parse_10k_cover(T0, _K.format(rows=fhn))
    assert (ev.kind, ev.exchanges) == ("COVER", frozenset({"NYSE"}))
    assert V.parse_8k_cover(T0, _COVER.format(rows=fhn)).kind == "NONE"  # the 8-K reader keeps its own rule
    # common stock and notes by column on two exchanges: which is where cannot be read (a break, not "not listed")
    col = ("Common Stock, $0.00001 par value per share 1.000% Notes due 2022 The NASDAQ Stock Market LLC New York Stock "
           "Exchange LLC")
    assert V.parse_10k_cover(T0, _K.format(rows=col)).kind == "BREAK"
    rows = V.table_rows("Common Stock ACME The Nasdaq Stock Market LLC 5.25% Notes due 2030 ACME30 The Nasdaq Global "
                        "Select Market Warrants NYSE Arca, Inc. ( ) ( )")
    assert [(r.title, r.common, r.exchange) for r in rows] == [
        ("Common Stock ACME The", True, "Nasdaq"), ("5.25% Notes due 2030 ACME30 The", False, "Nasdaq"),
        ("Warrants", False, "NYSE Arca")]


def test_a_10k_saying_none_under_12b_with_the_common_under_12g_is_read_as_written():
    nasdaq_legacy = ("Securities registered pursuant to Section 12(b) of the Act: Title of each class Name of each "
                     "exchange on which registered None Not applicable Securities registered pursuant to Section 12(g) "
                     "of the Act: Common Stock, par value $.01 per share (Title of class) Indicate by check mark if the "
                     "registrant is a well-known seasoned issuer")
    ev = V.parse_10k_cover(T0, nasdaq_legacy)
    assert (ev.kind, ev.exchanges, ev.reason) == ("COVER", frozenset(), "10-K: cover says none")
    assert ev.reason not in V.PROOF_REASONS  # it never proves kind (b)


def test_a_rights_row_after_the_exchange_is_still_not_read_as_a_wrapped_title():
    # FRED's 2019 8-K: the rights trade with the common and name no exchange of their own
    ev = V.parse_8k_cover(T0, _COVER.format(rows="Class A Common Stock, no par value FRED The NASDAQ Global Select Market "
                                                 "Share Purchase Rights"))
    assert (ev.kind, ev.exchanges) == ("COVER", frozenset({"Nasdaq"}))


def test_a_fund_name_after_a_par_value_is_not_a_second_listed_class():
    ev = V.parse_8a12b(T0, _8a("Common Shares of Beneficial Interest, NYSE Arca $.01 par value per share, of First Trust "
                               "CBOE S&P 500 VIX Tail Hedge Fund"))
    assert (ev.kind, ev.exchanges) == ("REG", frozenset({"NYSE Arca"}))
    sub = V.parse_form25(T0, _25NSE.format(x="NEW YORK STOCK EXCHANGE INC",
                                           c="Subordinated Units representing limited partnership interests"))
    assert sub.kind == "NONE"  # the common units stay listed when the subordinated units convert

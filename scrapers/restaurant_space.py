"""
Restaurant-SPACE tagger (J12, 2026-12-12; Jeff rule Dec 12 17:14: "no spaces").

A second-generation / conversion-only / closed restaurant space sold for its FF&E + lease, with no
operating business, is not a business for sale. Only operating businesses count.

    classify_space(text)  -> (verdict, reason)
        verdict 'space'     : space phrase(s) and no sign of an operating business   -> do NOT index
        verdict 'ambiguous' : space phrase(s) AND operating-business evidence         -> do NOT index, flag for review
        verdict 'operating' : no space phrase                                         -> index
    is_restaurant_space(text) -> reason string when the card is a space OR ambiguous (i.e. must not be
                                 indexed), else None. Use classify_space when the report needs the difference.

Only the text of the card is read; callers decide what a space card does (drop + log the reason).
"""
import html
import re
from typing import Optional, Tuple

_SPACE_PHRASES = [
    ("conversion only", r"\bconversion\s+only\b"),
    ("convert the space", r"\bconvert\s+the\s+space\b"),
    ("build-out cost", r"\b(?:below|under|fraction\s+of|less\s+than)?\s*(?:the\s+)?(?:original\s+)?build[\s-]?out\s+cost\b"),
    ("replacement cost", r"\breplacement\s+cost\b"),
    ("FF&E in place", r"\bff\s?&\s?e\s+(?:is\s+)?in\s+place\b"),
    ("second generation", r"\bsecond[\s-]generation\b|\b2nd[\s-]generation\b"),
    ("turnkey space", r"\bturn[\s-]?key\s+(?:restaurant\s+|bar\s+)?space\b"),
]
_SPACE_RE = [(name, re.compile(rx, re.I)) for name, rx in _SPACE_PHRASES]

# Evidence that an operating business (trading history) is being sold.
_OPERATING_RE = re.compile(
    r"\b(?:gross|annual|top[\s-]?line)\s+(?:sales|revenues?)\b|\bsales\s+of\s+\$|\brevenues?\s+of\b|\bebitda\b|\bcash\s*flow\b"
    r"|\bnet\s+income\b|\bprofits?\b|\bprofitable\b|\b\d+\s+years?\s+(?:of|in)\b|\b(?:for|over|more\s+than)\s+\d+\s+years\b"
    r"|\bloyal\s+(?:customer|following)|\bcustomer\s+base\b|\bestablished\b|\bsales\s+history\b|\bin\s+business\s+since\b"
    r"|\bexisting\s+business\b|\boperating\s+(?:restaurant|business)\b|\bcurrently\s+(?:operating|open)\b", re.I)


def space_phrases(text: Optional[str]):
    t = html.unescape(text or "").replace("\xa0", " ")
    return [name for name, rx in _SPACE_RE if rx.search(t)]


# "conversion only" / "convert the space" are explicit: the seller says the premises are for a new concept.
_HARD = {"conversion only", "convert the space"}


def classify_space(text: Optional[str]) -> Tuple[str, Optional[str]]:
    text = html.unescape(text or "").replace("\xa0", " ")
    hits = space_phrases(text)
    if not hits:
        return "operating", None
    reason = "restaurant space phrase: " + ", ".join(hits)
    if _HARD & set(hits):
        return "space", reason
    if _OPERATING_RE.search(text or ""):
        return "ambiguous", reason + " (but operating-business wording present; flagged, not indexed)"
    return "space", reason


def is_restaurant_space(text: Optional[str]) -> Optional[str]:
    verdict, reason = classify_space(text)
    return None if verdict == "operating" else reason

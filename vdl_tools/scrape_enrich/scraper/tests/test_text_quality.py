from vdl_tools.scrape_enrich.scraper.text_quality import (
    classify_text_quality,
    looks_like_bot_wall,
    looks_like_garbled_text,
)
from vdl_tools.shared_tools.web_summarization.make_page_text import JOIN_CHARS

LONG = "Real org text about climate work. " * 20

# Interleaved control bytes at a density (1 in 5 chars) well above
# GARBLED_RATIO, the shape of a mis-decoded response rather than real text.
GARBLED = "".join(chr(i % 20 + 1) if i % 5 == 0 else "x" for i in range(500))

WALL = "This website uses a security service to protect against malicious bots."
LONG_MENTIONS_WALL_VENDOR = "We serve this site through Cloudflare. " * 60


def test_quality_verdicts():
    assert classify_text_quality(LONG) == "ok"
    assert classify_text_quality("tiny") == "thin"
    assert classify_text_quality("THIS DOMAIN IS FOR SALE - act now " * 20) == "parked"
    assert classify_text_quality(None, num_errors=3) == "dead"
    assert classify_text_quality("", num_errors=0) == "empty"
    assert classify_text_quality(float("nan"), num_errors=1) == "dead"


def test_marketplace_names_are_parked_even_without_sale_wording():
    # A marketplace's own copy rarely uses the word "sale".
    assert classify_text_quality("Squadhelp -- premium domain marketplace. " * 10) == "parked"
    assert classify_text_quality("Buy on Afternic or Dan.com today. " * 10) == "parked"


def test_godaddy_expired_domain_page_is_parked():
    page = (
        "exampleschool.org is parked free, courtesy of GoDaddy.com. Get This Domain "
        "Related Search Topics Example School Real Estate Cheap Airfare Vacation Packages "
        "Copyright 1999-2026 GoDaddy, LLC. All rights reserved. Privacy Policy"
    ) * 2
    assert classify_text_quality(page) == "parked"
    # a real site whose footer credits its host is not parked
    assert classify_text_quality(LONG + "Website hosting courtesy of GoDaddy.") == "ok"


def test_garbled_is_a_verdict():
    assert looks_like_garbled_text(GARBLED)
    assert classify_text_quality(GARBLED) == "garbled"
    assert not looks_like_garbled_text(LONG)
    assert not looks_like_garbled_text("")
    assert not looks_like_garbled_text(None)


def test_bot_wall_is_a_verdict():
    assert looks_like_bot_wall(WALL)
    assert classify_text_quality(WALL) == "blocked"
    # a real page that merely mentions the vendor runs long; a wall does not
    assert not looks_like_bot_wall(LONG_MENTIONS_WALL_VENDOR)
    assert classify_text_quality(LONG_MENTIONS_WALL_VENDOR) == "ok"


def test_host_security_check_and_rate_limit_pages_are_walls():
    security_check = (
        "Checking the site connection security This page requires cookies to be "
        "enabled in your browser settings. Please check this setting and enable "
        "cookies (if disabled) exampleschool.org Checking the site connection security"
    )
    rate_limited = (
        "You have been rate-limited for making too many requests in a short time "
        "frame. Website owner? If you are the owner of this website, please contact "
        "your hosting provider."
    )
    for page in (security_check, rate_limited):
        assert looks_like_bot_wall(page)
        assert classify_text_quality(page) == "blocked"


def test_short_real_page_with_cookie_notice_is_not_a_wall():
    # Under WALL_MAX_CHARS, so only the wording keeps this from being a wall.
    page = (
        "Example Watershed Alliance restores creeks and wetlands across the valley "
        "with volunteer crews, school field trips and native plant nurseries. Join a "
        "Saturday planting or donate to our stream-monitoring program. This page "
        "requires cookies to remember your volunteer sign-up preferences."
    )
    assert len(page) < 1000
    assert not looks_like_bot_wall(page)
    assert classify_text_quality(page) == "ok"


def test_soft_404_pages_are_not_found():
    # HTTP 200 bodies from the scrape cache (profiled 2026-10-30). The fetcher stores
    # no text for a real 4xx answer, so these are the only not-found screens it sees.
    squarespace = (
        "We couldn't find the page you were looking for. This is either because: You can "
        "return to our homepage by clicking here, or you can try searching for the content "
        "you are seeking by clicking here. Woodside High School, 199 Churchill Avenue"
    )
    wordpress = (
        "Oops! That page can't be found. It looks like nothing was found at this location. "
        "Maybe try a search? 2025 Delta Gamma. All rights reserved."
    )
    apache = (
        "The requested URL was not found on this server. Additionally, a 404 Not Found error "
        "was encountered while trying to use an ErrorDocument to handle the request."
    )
    for page in (squarespace, wordpress, apache, "Page not found."):
        assert classify_text_quality(page) == "not_found"
    # a real page that merely says it runs past WALL_MAX_CHARS: a blog widget with no posts
    assert classify_text_quality(LONG * 2 + "No Results Found. The page you requested could not be found.") == "ok"


def test_not_found_is_judged_on_the_first_page_of_combined_text():
    home = "URL: https://example.org/\nTEXT: Example Watershed Alliance restores creeks and wetlands with volunteer crews."
    missing = (
        "URL: https://example.org/apps\nTEXT: The page you are looking for might have been "
        "removed, had its name changed, or is temporarily unavailable."
    )
    # a brief real home page followed by a not-found subpage is the org's page
    assert classify_text_quality(home + JOIN_CHARS + missing) == "ok"
    # a not-found home page followed by another not-found page is still nothing
    assert classify_text_quality(missing + JOIN_CHARS + missing.replace("/apps", "/news")) == "not_found"
    # a not-found home page with real subpages behind it is a site with content
    assert classify_text_quality(missing + JOIN_CHARS + "URL: https://example.org/about\nTEXT: " + LONG * 2) == "ok"


def test_verdict_precedence_garbled_beats_parked_beats_blocked():
    # A garbled parked page (a scrape that half-decoded a for-sale listing)
    # is garbled first: there is no reliable "for sale" text to trust in it.
    half_decoded = GARBLED + "domain is for sale"
    assert classify_text_quality(half_decoded) == "garbled"


# GoDaddy's current for-sale lander, as Firecrawl renders it (vendor pilot,
# Oct 2026): the domain sits on its own line between "The domain name" and
# "is for sale!", so no fixed marker phrase spans it.
GODADDY_LANDER = """Excellent
4.5 out of 5
Trustpilot
###### The domain name
## RowdyCreek.com
###### is for sale!
#### Get this domain
Own it today for $3,995, or select Lease to Own.
Buy now
""" + "Free transaction support. Fast & easy transfers. " * 5


def test_godaddy_split_line_lander_is_parked():
    assert classify_text_quality(GODADDY_LANDER) == "parked"
    # the short layout, with the domain on the line above
    assert classify_text_quality("# sekr.org\n\nis for sale!\n\nSimple, secure purchase & transfer") == "parked"
    # Atom (formerly Squadhelp) and GoDaddy's registered-but-unused page, both
    # passing as ok or thin in the scrape cache before this rule
    assert classify_text_quality("# skur.com is for sale! See it live. Strong buyer interest. " * 5) == "parked"
    assert classify_text_quality("This domain is registered, but may still be available. Powered by") == "parked"
    assert classify_text_quality("# cygnetenergy.co.uk is for sale! Verified domain seller. " * 5) == "parked"


def test_ordinary_for_sale_wording_is_not_parked():
    for text in (
        "Our 2026 calendar is for sale at the front desk. " + LONG,
        "The building at 12 Main St. is for sale, and the trust hopes to buy it. " + LONG,
        "Version 2.0 is for sale to member libraries. " + LONG,
        "Visit example.org. Local honey is for sale every Saturday. " + LONG,
        # Real CFT pages that "is available for purchase" marked parked (VIB-236 pilot, Dec 2026).
        "SPAN is available for purchase through your local distributor. " + LONG,
        "The Almanor Basin water trail map is available for purchase. " + LONG,
        "Today, a 27-acre hillside adjacent to Mt. Storm Park is available for purchase. " + LONG,
    ):
        assert classify_text_quality(text) == "ok", text[:40]

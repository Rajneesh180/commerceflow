"""Browser smoke tests against the static, archived evidence viewer."""
import os
from playwright.sync_api import sync_playwright, expect

url = os.environ.get("DEMO_URL", "http://127.0.0.1:8000")
with sync_playwright() as p:
    browser = p.chromium.launch()
    page = browser.new_page(viewport={"width": 1280, "height": 800})
    errors = []
    page.on("pageerror", lambda e: errors.append(str(e)))
    page.goto(url.rstrip("/") + "/evidence.html")
    expect(page.locator("#status")).to_contain_text("Evidence loaded")
    expect(page.locator("#cards")).to_contain_text("1,067,371")
    expect(page.locator("#cards")).to_contain_text("20,073")
    expect(page.locator("#summary")).to_contain_text("3.18×")
    expect(page.locator("#benchmark .bar-row")).to_have_count(4)
    page.select_option("#metric", "p99")
    expect(page.locator("#summary")).to_contain_text("70.3% reduction")
    page.select_option("#metric", "seconds")
    expect(page.locator("#summary")).to_contain_text("68.5% reduction")
    page.select_option("#metric", "throughput")
    expect(page.locator("#summary")).to_contain_text("3.18×")
    expect(page.locator("#daily tr")).to_have_count(4)
    page.select_option("#date", "2009-12-03")
    expect(page.locator("#daily tr")).to_have_count(1)
    expect(page.locator("#daily")).to_contain_text("3,002")
    page.select_option("#date", "")
    expect(page.locator("#daily tr")).to_have_count(4)
    expect(page.locator("#checks li")).to_have_count(8)
    expect(page.locator("#bench-link")).to_have_attribute("href", "https://github.com/Rajneesh180/commerceflow/actions/runs/46400714113")
    expect(page.locator("#recovery-link")).to_have_attribute("href", "https://github.com/Rajneesh180/commerceflow/actions/runs/46402248175")
    page.screenshot(path="demo-desktop.png", full_page=True)
    page.set_viewport_size({"width": 390, "height": 844})
    assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth"), "Mobile page overflows viewport"
    page.screenshot(path="demo-mobile.png", full_page=True)
    assert not errors, errors
    # Verify a failed fetch produces a clear error rather than invented data.
    page.route("**/evidence.json", lambda route: route.fulfill(status=503, body="Unavailable"))
    page.reload()
    expect(page.locator("#status")).to_contain_text("Archived evidence unavailable")
    expect(page.locator("#cards .card")).to_have_count(0)
    browser.close()
print("Desktop/mobile evidence viewer, filters, metrics, provenance and error state passed")

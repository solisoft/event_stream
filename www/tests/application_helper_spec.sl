describe("View helpers") do
    test("formats headings and excerpts") do
        assert_eq(capitalize(""), "")
        assert_eq(capitalize("écrit"), "Écrit")
        assert_eq(truncate_text("topics", 0, "..."), "")
        assert_eq(truncate_text("topics", 2, "..."), "..")
        assert_eq(capitalize("topic"), "Topic")
        assert_eq(truncate_text("abc", 3, "..."), "abc")
        assert_eq(truncate_text("topics", 5, "..."), "to...")
    end

    test("escapes labels and classes in links") do
        assert_contains(link_to("<a>", "/docs"), "&lt;a&gt;")
        assert_contains(link_to_class("Docs", "https://example.org", "a&b"), "a&amp;b")
    end

    test("keeps relative paths, query strings and fragments") do
        for url in ["docs/api", "api?key=a:b", "docs#api", "mailto:a@example.org", "#section"]
            assert_eq(_safe_link_url(url), url)
        end
        assert_eq(_safe_link_url("custom:scheme"), "#")
    end

    test("inflects nouns") do
        assert_eq(pluralize(1, "entry", "entries"), "1 entry")
        assert_eq(pluralize(0, "entry", "entries"), "0 entries")
        assert_eq(pluralize_simple(1, "topic"), "1 topic")
        assert_eq(pluralize_simple(2, "topic"), "2 topics")
    end
end

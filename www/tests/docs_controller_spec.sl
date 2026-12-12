describe("Documentation") do
    test("serves each chapter") do
        chapters = ["", "/demo", "/api", "/cli", "/clients", "/changelog", "/roadmap", "/storage", "/cluster", "/tools"]
        for chapter in chapters
            response = get("/docs" + chapter)
            assert_eq(res_status(response), 200)
            assert_contains(res_body(response), "<h1")
        end
    end

    test("explains where the demo stores its data") do
        response = get("/docs/demo")
        assert_contains(res_body(response), "temporary directory")
        assert_contains(res_body(response), "DEMO OK")
    end
end

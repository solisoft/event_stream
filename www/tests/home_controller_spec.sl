describe("Home") do
    test("serves the landing page") do
        assert_eq(res_status(get("/")), 200)
    end

    test("reports health") do
        response = get("/health")
        assert_eq(res_status(response), 200)
        assert_contains(res_body(response), "ok")
    end
end

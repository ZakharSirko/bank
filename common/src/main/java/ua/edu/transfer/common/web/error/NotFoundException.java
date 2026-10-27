package ua.edu.transfer.common.web.error;

/** A requested resource does not exist: HTTP 404, with a resource-specific problem title ("Account not found"). */
public class NotFoundException extends RuntimeException {

    private final String title;

    public NotFoundException(String detail) {
        this("Not found", detail);
    }

    protected NotFoundException(String title, String detail) {
        super(detail);
        this.title = title;
    }

    public String title() {
        return title;
    }
}

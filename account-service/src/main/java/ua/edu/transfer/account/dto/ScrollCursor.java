package ua.edu.transfer.account.dto;

import ua.edu.transfer.common.web.error.InvalidRequestException;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import java.util.UUID;

/**
 * Position in a keyset listing of accounts ordered by (createdAt, id) descending: the last account returned. Opaque to
 * clients (base64url of "createdAt|id").
 */
public record ScrollCursor(Instant createdAt, UUID id) {

    public String encode() {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString((createdAt + "|" + id).getBytes(StandardCharsets.UTF_8));
    }

    public static ScrollCursor decode(String cursor) {
        try {
            String[] parts = new String(Base64.getUrlDecoder().decode(cursor), StandardCharsets.UTF_8).split("\\|", 2);
            return new ScrollCursor(Instant.parse(parts[0]), UUID.fromString(parts[1]));
        } catch (IllegalArgumentException | ArrayIndexOutOfBoundsException | DateTimeParseException exception) {
            throw new InvalidRequestException("Invalid cursor");
        }
    }
}

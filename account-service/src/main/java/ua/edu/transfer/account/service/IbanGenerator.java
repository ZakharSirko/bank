package ua.edu.transfer.account.service;

import java.security.SecureRandom;


final class IbanGenerator {

    private static final SecureRandom RANDOM = new SecureRandom();

    private IbanGenerator() {
    }

    static String next() {
        StringBuilder sb = new StringBuilder("UA");
        for (int position = 0; position < 27; position++) {
            sb.append(RANDOM.nextInt(10));
        }
        return sb.toString();
    }
}

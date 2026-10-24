package ua.edu.transfer.fraud.rules;

import ua.edu.transfer.fraud.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Усе, що потрібно правилам, зібране заздалегідь: правила - чисті функції без доступу до БД,
 * тож їх легко тестувати й пояснювати.
 *
 * @param recentCount   скільки переказів цей ініціатор уже зробив у ковзному вікні (без поточного)
 * @param recentAmount  їхня сума в тій самій валюті
 * @param recipientKnown ініціатор уже успішно переказував цьому отримувачу
 */
public record CheckContext(
        UUID transferId,
        UUID initiatorKey,
        UUID sourceAccountId,
        UUID destinationAccountId,
        BigDecimal amount,
        CurrencyCode currency,
        Instant checkedAt,
        long recentCount,
        BigDecimal recentAmount,
        boolean recipientKnown,
        boolean sourceBlocked,
        boolean destinationBlocked
) {
}

package ua.edu.transfer.transfers.domain;

/**
 * Стан = на що саме чекає сага зараз. Кожен стан очікування має рівно одну "вихідну" команду,
 * яку можна безпечно відправити повторно (див. SagaCommand.forStatus).
 */
public enum TransferStatus {
    FRAUD_CHECK,      // чекаємо рішення антифроду
    MANUAL_REVIEW,    // чекаємо рішення оператора
    RESERVING,        // чекаємо підтвердження резерву коштів
    CREDITING,        // чекаємо підтвердження зарахування отримувачу
    COMPLETING,       // чекаємо фіналізації списання
    COMPENSATING,     // чекаємо зняття резерву (компенсація)
    COMPLETED,        // кінцевий: успіх
    REJECTED,         // кінцевий: відхилено до будь-яких змін балансів (антифрод, брак коштів)
    FAILED,           // кінцевий: збій, компенсація виконана
    ACTION_REQUIRED;  // кінцевий для саги: результат невідомий, потрібне втручання оператора / звірка

    /** Чекаємо відповіді від іншого сервісу (для таких станів діє таймаут і повтор команди). */
    public boolean isWaitingForParticipant() {
        return switch (this) {
            case FRAUD_CHECK, RESERVING, CREDITING, COMPLETING, COMPENSATING -> true;
            default -> false;
        };
    }

    public boolean isTerminal() {
        return switch (this) {
            case COMPLETED, REJECTED, FAILED, ACTION_REQUIRED -> true;
            default -> false;
        };
    }
}

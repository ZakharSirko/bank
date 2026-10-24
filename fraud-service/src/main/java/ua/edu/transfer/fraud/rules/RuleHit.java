package ua.edu.transfer.fraud.rules;

/** Спрацювання правила: код (іде в причину рішення), вага (додається до score) і пояснення для оператора. */
public record RuleHit(String code, int weight, String detail) {
}

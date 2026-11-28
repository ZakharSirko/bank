package ua.edu.transfer.fraud.rules;

/**
 * A rule hit: code (goes into the decision reason), weight (added to the score) and an explanation for the operator.
 */
public record RuleHit(String code, int weight, String detail) {
}

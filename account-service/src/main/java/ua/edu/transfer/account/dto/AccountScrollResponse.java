package ua.edu.transfer.account.dto;

import java.util.List;

/**
 * A keyset page of accounts. nextCursor: pass it as cursor for the next page (null: last page). partial: some shard's
 * database could not be read, its accounts are missing (unavailableShards); retry later for a complete list.
 */
public record AccountScrollResponse<T>(List<T> content, String nextCursor, boolean partial, List<Integer> unavailableShards) {
}

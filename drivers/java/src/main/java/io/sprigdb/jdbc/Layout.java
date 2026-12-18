package io.sprigdb.jdbc;

import java.util.ArrayList;
import java.util.List;

/**
 * Where the server says the tenant's data is served (frame kind 128, SE2496): {@code node} is the answering node's
 * native host:port, {@code units} the tenant's unit first. No units: any node serves the tenant, stay where you are.
 */
public record Layout(String node, List<UnitLayout> units) {
    /** One unit's leader (empty during an election), voting copies and read copies, as native host:port. */
    public record UnitLayout(long unit, String leader, List<String> voters, List<String> learners) { }

    static Layout decode(byte[] body) {
        String node = "";
        List<UnitLayout> units = new ArrayList<>();
        for (Proto.Field f : Proto.fields(body)) {
            if (f.num == 1) {
                node = f.str();
            } else if (f.num == 2) {
                long unit = 0;
                String leader = "";
                List<String> voters = new ArrayList<>(), learners = new ArrayList<>();
                for (Proto.Field x : Proto.fields(f.bytes)) {
                    switch (x.num) {
                        case 1 -> unit = x.u;
                        case 2 -> leader = x.str();
                        case 3 -> voters.add(x.str());
                        case 4 -> learners.add(x.str());
                        default -> { }
                    }
                }
                units.add(new UnitLayout(unit, leader, voters, learners));
            }
        }
        return new Layout(node, units);
    }
}

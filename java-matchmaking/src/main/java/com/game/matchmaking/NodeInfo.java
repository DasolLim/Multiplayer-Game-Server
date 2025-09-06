package com.game.matchmaking;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import java.util.*;

@Component
public class NodeRegistry {

    private final List<NodeInfo> nodes = new ArrayList<>();

    public NodeRegistry(@Value("${nodes.list}") List<String> list) {
        // each entry: "regionId,host,port"
        for (String s : list) {
            String[] parts = s.split(",");
            if (parts.length == 3) {
                nodes.add(new NodeInfo(parts[0], parts[1], Integer.parseInt(parts[2])));
            }
        }
    }

    public List<NodeInfo> getNodes() { return nodes; }
}

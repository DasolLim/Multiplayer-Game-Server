package com.game.matchmaking;

import org.springframework.web.bind.annotation.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

@RestController
public class MatchmakingController {

    private final NodeRegistry registry;
    private final AtomicInteger rr = new AtomicInteger(0);

    public MatchmakingController(NodeRegistry registry) {
        this.registry = registry;
    }

    @PostMapping("/join")
    public Map<String, Object> join(@RequestBody Map<String, Object> body) {
        List<NodeInfo> nodes = registry.getNodes();
        if (nodes.isEmpty()) {
            return Map.of("error", "no-nodes");
        }
        int idx = Math.abs(rr.getAndIncrement()) % nodes.size();
        NodeInfo n = nodes.get(idx);
        return Map.of("host", n.host(), "port", n.port(), "region", n.regionId());
    }

    @GetMapping("/nodes")
    public List<NodeInfo> nodes() {
        return registry.getNodes();
    }

    @GetMapping("/health")
    public String health() { return "OK"; }
}

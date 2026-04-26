package engine.kvs;

import engine.webserver.Server;
import engine.tools.Logger;

public class Coordinator extends engine.generic.Coordinator {
    private static final Logger logger = Logger.getLogger(Coordinator.class);

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            System.out.println("Usage: Coordinator <port>");
            System.exit(1);
        }
        int port = Integer.parseInt(args[0]);
        Server.port(port);
        registerRoutes();

        Server.get("/", (req, res) -> {
            res.type("text/html");
            return "<html><body><h1>KVS Coordinator</h1>" + workerTable() + "</body></html>";
        });

        logger.info("KVS Coordinator started on port " + port);
    }
}

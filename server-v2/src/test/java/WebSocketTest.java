import javax.websocket.*;
import java.net.URI;

@ClientEndpoint
public class WebSocketTest {

    @OnOpen
    public void onOpen(Session session) {
        System.out.println("WebSocket connected!");
    }

    @OnMessage
    public void onMessage(String message) {
        System.out.println("WebSocket received: " + message);
    }

    @OnError
    public void onError(Session session, Throwable error) {
        error.printStackTrace();
    }

    public static void main(String[] args) throws Exception {
        WebSocketContainer container =
                ContainerProvider.getWebSocketContainer();

        Session session = container.connectToServer(
                WebSocketTest.class,
                URI.create("ws://localhost:8080/server-v2/leaderboard/7")
        );

        System.out.println("Connected. Press Enter to disconnect.");
        System.in.read();

        session.close();
    }
}
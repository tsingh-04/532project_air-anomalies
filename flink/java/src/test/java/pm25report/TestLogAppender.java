package pm25report;

import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

public class TestLogAppender extends AbstractAppender {

    private final List<String> messages =
            new CopyOnWriteArrayList<>();

    public TestLogAppender() {
        super("TestLogAppender", null, null, true,
                Property.EMPTY_ARRAY);
    }

    @Override
    public void append(LogEvent event) {
        messages.add(
                event.getLoggerName() + " | " +
                        event.getLevel() + " | " +
                        event.getMessage().getFormattedMessage()
        );
    }

    public List<String> getMessages() {
        return messages;
    }
}

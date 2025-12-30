package peersim.PULP;
//*************************Same Class as Kademlia******
import peersim.core.CommonState;

/**
 * This class defines a simple event. A simple event is characterized only by its type.
 *
 * @author Daniele Furlan, Maurizio Bonani
 * @version 1.0
 */
public class SimpleEvent 
{
    /**
     * The identifier of the type of the event.
     */

    public static final int EVT_SEED   = 101;
    public static final int EVT_SAMPLE = 102;
    public static final int EVT_PULL = 103;


    protected int type;

    protected long slot;


    public long timestamp;

    public SimpleEvent() {
        this.timestamp = CommonState.getTime();
    }
    public SimpleEvent(int kind, long slot) {
        this.type = kind;
        this.slot = slot;
    }

    /**
     * Initializes the type of the event.
     *
     * @param type
     *            The identifier of the type of the event
     */
    public SimpleEvent(int type) {
        this();
        this.type = type;
    }

    /**
     * Gets the type of the event.
     *
     * @return The type of the current event.
     */
    public int getType() {
        return this.type;
    }
    public long getSlot() {
        return this.slot;
    }


}
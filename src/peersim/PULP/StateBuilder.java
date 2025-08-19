package peersim.PULP;
//*************************Same Class as Kademlia******

import peersim.config.Configuration;
import peersim.core.Network;
import peersim.core.Node;
import peersim.edsim.EDSimulator;
import peersim.transport.Transport;

/**
 * Initialization class that performs the bootsrap filling the k-buckets of all initial nodes.<br>
 * In particular every node is added to the routing table of every other node in the network. In the end however the various nodes
 * doesn't have the same k-buckets because when a k-bucket is full a random node in it is deleted.
 *
 * @author Daniele Furlan, Maurizio Bonani
 * @version 1.0
 */
public class StateBuilder implements peersim.core.Control {

    private static final String PAR_PROT = "protocol";
    private static final String PAR_TRANSPORT = "transport";

    private String prefix;
    private int pulpID;
    private int transportid;


    public StateBuilder(String prefix) {
        this.prefix = prefix;
        pulpID = Configuration.getPid(this.prefix + "." + PAR_PROT);
        transportid = Configuration.getPid(this.prefix + "." + PAR_TRANSPORT);
    }

    // ______________________________________________________________________________________________
    public final PulpProtocol get(int i) {
        return ((PulpProtocol) (Network.get(i)).getProtocol(pulpID));
    }

    // ______________________________________________________________________________________________
    public final Transport getTr(int i) {
        return ((Transport) (Network.get(i)).getProtocol(transportid));
    }

    // ______________________________________________________________________________________________
    public static void o(Object o) {
        System.out.println(o);
    }



    // ______________________________________________________________________________________________
    public boolean execute() {

        // Sort the network by nodeId (Ascending)

//        Node proposer = CustomDistribution.blockProposerNode;
//        int pid = pulpID;
//        EDSimulator.add(0,
//                new SimpleEvent(PulpProtocol.EVT_SEED),   proposer, pid);
//        EDSimulator.add(PulpProtocol.HALF_SLOT_MS,
//                new SimpleEvent(PulpProtocol.EVT_SAMPLE), proposer, pid);

        return false;
    }

} // end execute()



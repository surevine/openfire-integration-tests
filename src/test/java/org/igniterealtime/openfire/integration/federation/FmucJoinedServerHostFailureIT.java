package org.igniterealtime.openfire.integration.federation;

import org.junit.jupiter.api.Tag;

/**
 * How FMUC (XEP-0289) recovers when the host of the second server, whose room muc4 is joined by muc2 on the first,
 * fails: the link between the servers goes silent (nothing gets through, nothing is closed), the second server's
 * process is killed and started again, and only then does the link come back. See {@link BaseFmucRestartIT} for the
 * scenario and the outcomes that each test reports.
 */
@Tag("fmuc")
public class FmucJoinedServerHostFailureIT extends BaseFmucRestartIT {
    @Override
    protected boolean restartsJoiningServer() {
        return false;
    }

    @Override
    protected Failure failure() {
        return Failure.HOST_FAILURE;
    }
}

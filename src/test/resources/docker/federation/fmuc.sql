-- Description: FMUC (XEP-0289, federated MUC) between room muc2 on the first server and room muc4 on the second
-- The same script is applied to both servers: muc2 exists only on the first and muc4 only on the second, so each UPDATE
-- changes a row on one server only. Apart from fmucInboundNodes, the values are those that the admin console's
-- Federation page of a room stores. Rooms muc1 and muc3 are not federated, so that tests can show that nothing crosses
-- between them.
--
-- fmucInboundNodes lists the rooms that may join a room, one address per line: Openfire reads NULL as "every room may
-- join" and an empty string as "no room may join" (MUCRoom.setFmucInboundNodes). The admin console has no field for it,
-- and keeps what is stored when it saves the Federation page. Each federated room here lists exactly the rooms that may
-- join it, so that a room that is not listed (muc3, or a room of the fake FMUC node that the tests name "unlisted") is
-- one that its administrator has not permitted.

-- FMUC is off by default, for the whole server.
INSERT INTO ofProperty (name, propValue)
VALUES ('xmpp.muc.room.fmuc.enabled', 'true')
    ON CONFLICT (name) DO UPDATE SET propValue = 'true';

-- Shorter timings for an FMUC that watches the link between the rooms and repairs a federation after a failure (in
-- seconds, with the defaults that such an implementation may take): a join that is not answered times out after 10
-- (30), a failed join is retried after 2, doubling to 10 (5 and 60), a probe follows what was sent after 1 (5), an idle
-- link is probed every 20 (300), and a probe that is not answered within 10 is a failure (30). The tests' expectations
-- about the link (how soon a failure is noticed, and how soon a federation is re-established and what it recovers)
-- assume these timings. The link timeout keeps its default of 10, after which the occupants of a room that cannot be
-- reached are shown as leaving: the tests rely on that default. A silent network failure that is to go unnoticed must
-- therefore be shorter than the probe timeout of 10, and a stopped or crashed server is shown leaving within a probe
-- timeout and a link timeout of its connections closing, a failed host (whose connections stay open) within a probe
-- interval, a probe timeout and a link timeout. Openfire 5.2.0 and earlier have none of these properties and ignore
-- them.
INSERT INTO ofProperty (name, propValue) VALUES
    ('xmpp.muc.room.fmuc.join.timeout', '10'),
    ('xmpp.muc.room.fmuc.retry.initial', '2'),
    ('xmpp.muc.room.fmuc.retry.max', '10'),
    ('xmpp.muc.room.fmuc.link.confirm-delay', '1'),
    ('xmpp.muc.room.fmuc.link.probe-interval', '20'),
    ('xmpp.muc.room.fmuc.link.probe-timeout', '10')
    ON CONFLICT (name) DO UPDATE SET propValue = EXCLUDED.propValue;

-- First server: muc2 joins muc4 on the second server (its outbound node), in master-master mode (0). The only room that
-- may join muc2 is a room of the fake FMUC node of the tests (FederatedTestEnvironment.FMUC_PERMITTED_PEER_ROOM).
UPDATE ofMucRoom
   SET fmucEnabled = 1, fmucOutboundNode = 'muc4@conference.xmpp2.localhost.example', fmucOutboundMode = 0,
       fmucInboundNodes = 'permitted@fmuc-peer.xmpp2.localhost.example'
 WHERE name = 'muc2';

-- Second server: muc4 accepts federation, has no outbound node of its own, and may be joined by muc2 only.
UPDATE ofMucRoom
   SET fmucEnabled = 1, fmucOutboundNode = NULL, fmucOutboundMode = 0,
       fmucInboundNodes = 'muc2@conference.xmpp1.localhost.example'
 WHERE name = 'muc4';

-- Description: The hold-and-repeat layer of FMUC (rules R73 to R75 of the FMUC profile), for both servers
-- Applied with fmuc.sql, when the system property openfire.it.fmuc.hold-and-repeat is true (the Maven profile
-- fmuc-hold-and-repeat). Each side keeps a copy of what it sends to its peer until a probe confirms it; after a failure
-- the link is Unconfirmed, and the copies are sent again once a probe is answered, without a new join. An Openfire that
-- does not know the property ignores it.

INSERT INTO ofProperty (name, propValue)
VALUES ('xmpp.muc.room.fmuc.link.hold-and-repeat', 'true')
    ON CONFLICT (name) DO UPDATE SET propValue = 'true';

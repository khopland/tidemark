package io.github.khopland.tidemark.web;

import java.io.ByteArrayInputStream;
import java.io.StringWriter;
import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.transform.OutputKeys;
import javax.xml.transform.Transformer;
import javax.xml.transform.TransformerConfigurationException;
import javax.xml.transform.TransformerException;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;

import org.jspecify.annotations.Nullable;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.xml.sax.InputSource;
import org.xml.sax.helpers.DefaultHandler;

/**
 * Atom (RFC 4287), RSS 2.0 and RSS 1.0 documents. Parsed with external entities and DTDs off, so
 * a document can't make the parser read files or other addresses.
 */
final class XmlFeeds {

    static final String ATOM = "http://www.w3.org/2005/Atom";
    private static final String RDF = "http://www.w3.org/1999/02/22-rdf-syntax-ns#";
    private static final String CONTENT = "http://purl.org/rss/1.0/modules/content/";
    private static final String DUBLIN_CORE = "http://purl.org/dc/elements/1.1/";

    private static final ThreadLocal<DocumentBuilder> BUILDER = ThreadLocal.withInitial(XmlFeeds::newBuilder);
    private static final ThreadLocal<Transformer> WRITER = ThreadLocal.withInitial(XmlFeeds::newWriter);

    private XmlFeeds() {}

    static FeedDocument parse(byte[] body, URI address) throws Exception {
        return parse(body, address, null, null);
    }

    /**
     * Parses an Atom or RSS document, optionally overriding which Atom {@code <link rel="...">}
     * attributes point to older and newer documents (defaults to RFC 5005 {@code prev-archive}/{@code next}
     * for older and {@code next-archive}/{@code previous} for newer).
     */
    static FeedDocument parse(byte[] body, URI address, @Nullable String olderRel, @Nullable String newerRel) throws Exception {
        DocumentBuilder builder = BUILDER.get();
        builder.reset();
        Element root = builder.parse(new InputSource(new ByteArrayInputStream(body))).getDocumentElement();
        String name = root.getLocalName();
        if (ATOM.equals(root.getNamespaceURI()) && "feed".equals(name)) {
            return atom(root, address, olderRel, newerRel);
        }
        Element channel = child(root, null, "channel");
        if ("rss".equals(name) && channel != null) {
            return rss(channel, channel, address, olderRel, newerRel);
        }
        if (RDF.equals(root.getNamespaceURI()) && "RDF".equals(name)) {
            return rss(root, channel != null ? channel : root, address, olderRel, newerRel);
        }
        throw new IllegalStateException(Http.safe(address) + " isn't an Atom, RSS or JSON Feed document: its root element is "
            + root.getTagName());
    }

    private static FeedDocument atom(Element feed, URI address, @Nullable String olderRel, @Nullable String newerRel)
            throws TransformerException {
        FeedDocument.Items out = new FeedDocument.Items(address, FeedDates.parse(text(feed, ATOM, "updated")));
        for (Element entry : children(feed, ATOM, "entry")) {
            Instant updated = FeedDates.parse(text(entry, ATOM, "updated"));
            Instant published = FeedDates.parse(text(entry, ATOM, "published"));
            String link = link(entry, "");
            out.add(text(entry, ATOM, "id"), updated != null ? updated : published, published, text(entry, ATOM, "title"),
                link != null ? link : link(entry, "alternate"), text(entry, ATOM, "summary"),
                atomContent(child(entry, ATOM, "content")), write(entry), atomCategories(entry));
        }
        return document(out, feed, address, olderRel, newerRel);
    }

    private static FeedDocument rss(Element parent, Element channel, URI address, @Nullable String olderRel, @Nullable String newerRel)
            throws TransformerException {
        FeedDocument.Items out = new FeedDocument.Items(address, null);
        for (Element item : children(parent, null, "item")) {
            String guid = text(item, null, "guid");
            Instant published = FeedDates.parse(text(item, null, "pubDate"));
            Instant time = published != null ? published : FeedDates.parse(text(item, DUBLIN_CORE, "date"));
            Instant updated = FeedDates.parse(text(item, ATOM, "updated"));
            out.add(guid != null ? guid : FeedDocument.blankToNull(item.getAttributeNS(RDF, "about")),
                updated != null && (time == null || updated.isAfter(time)) ? updated : time, published, text(item, null, "title"),
                text(item, null, "link"), text(item, null, "description"), text(item, CONTENT, "encoded"),
                write(item), rssCategories(item));
        }
        return document(out, channel, address, olderRel, newerRel);
    }

    /**
     * Extracts Atom {@code <content>}: preserves inner XML markup when the element contains child XML
     * elements (such as {@code type="application/xml"} or {@code type="xhtml"}), otherwise returns text.
     */
    private static @Nullable String atomContent(@Nullable Element content) throws TransformerException {
        if (content == null) {
            return null;
        }
        boolean hasChildElements = false;
        for (Node n = content.getFirstChild(); n != null; n = n.getNextSibling()) {
            if (n instanceof Element) {
                hasChildElements = true;
                break;
            }
        }
        if (!hasChildElements) {
            return FeedDocument.blankToNull(content.getTextContent());
        }
        StringBuilder out = new StringBuilder();
        for (Node n = content.getFirstChild(); n != null; n = n.getNextSibling()) {
            if (n instanceof Element childElement) {
                out.append(write(childElement));
            }
        }
        return FeedDocument.blankToNull(out.toString());
    }

    private static List<FeedItem.Category> atomCategories(Element entry) {
        List<Element> elems = children(entry, ATOM, "category");
        if (elems.isEmpty()) {
            return List.of();
        }
        List<FeedItem.Category> categories = new ArrayList<>(elems.size());
        for (Element el : elems) {
            String term = FeedDocument.blankToNull(el.getAttribute("term"));
            if (term != null) {
                categories.add(new FeedItem.Category(
                    term,
                    FeedDocument.blankToNull(el.getAttribute("scheme")),
                    FeedDocument.blankToNull(el.getAttribute("label"))));
            }
        }
        return categories;
    }

    private static List<FeedItem.Category> rssCategories(Element item) {
        List<Element> elems = children(item, null, "category");
        if (elems.isEmpty()) {
            return List.of();
        }
        List<FeedItem.Category> categories = new ArrayList<>(elems.size());
        for (Element el : elems) {
            String term = FeedDocument.blankToNull(el.getTextContent());
            if (term != null) {
                categories.add(new FeedItem.Category(term, FeedDocument.blankToNull(el.getAttribute("domain")), null));
            }
        }
        return categories;
    }

    /** With the links of RFC 5005 unless custom {@code olderRel}/{@code newerRel} were configured. */
    private static FeedDocument document(
        FeedDocument.Items items, Element feed, URI address, @Nullable String olderRel, @Nullable String newerRel
    ) {
        Map<String, URI> links = new LinkedHashMap<>();
        for (Element el : children(feed, ATOM, "link")) {
            String rel = el.getAttribute("rel");
            URI href = Http.resolve(address, el.getAttribute("href"));
            if (href != null) {
                links.putIfAbsent(rel, href);
            }
        }
        URI older = olderRel != null ? links.get(olderRel)
            : links.getOrDefault("prev-archive", links.get("next"));
        URI newer = newerRel != null ? links.get(newerRel)
            : links.getOrDefault("next-archive", links.get("previous"));
        return items.document(links.get("self"), older, newer, links);
    }

    private static @Nullable String link(Element parent, String rel) {
        return children(parent, ATOM, "link").stream().filter(link -> rel.equals(link.getAttribute("rel")))
            .map(link -> link.getAttribute("href")).findFirst().orElse(null);
    }

    private static List<Element> children(Element parent, @Nullable String namespace, String name) {
        List<Element> found = new ArrayList<>();
        for (Node node = parent.getFirstChild(); node != null; node = node.getNextSibling()) {
            if (node instanceof Element element && name.equals(element.getLocalName())
                && (namespace == null ? isPlain(element) : namespace.equals(element.getNamespaceURI()))) {
                found.add(element);
            }
        }
        return found;
    }

    private static boolean isPlain(Element element) {
        String namespace = element.getNamespaceURI();
        return namespace == null || namespace.isEmpty() || namespace.equals("http://purl.org/rss/1.0/")
            || namespace.equals("http://my.netscape.com/rdf/simple/0.9/");
    }

    private static @Nullable Element child(Element parent, @Nullable String namespace, String name) {
        List<Element> found = children(parent, namespace, name);
        return found.isEmpty() ? null : found.getFirst();
    }

    private static @Nullable String text(Element parent, @Nullable String namespace, String name) {
        Element child = child(parent, namespace, name);
        return child == null ? null : FeedDocument.blankToNull(child.getTextContent());
    }

    private static String write(Element element) throws TransformerException {
        StringWriter out = new StringWriter();
        WRITER.get().transform(new DOMSource(element), new StreamResult(out));
        return out.toString();
    }

    private static DocumentBuilder newBuilder() {
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setNamespaceAware(true);
        factory.setExpandEntityReferences(false);
        factory.setXIncludeAware(false);
        try {
            factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
            factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
            factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
            factory.setFeature("http://apache.org/xml/features/nonvalidating/load-external-dtd", false);
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
            DocumentBuilder builder = factory.newDocumentBuilder();
            builder.setErrorHandler(new DefaultHandler());
            return builder;
        } catch (ParserConfigurationException e) {
            throw new IllegalStateException("The JDK's XML parser can't be made safe for feeds", e);
        }
    }

    private static Transformer newWriter() {
        TransformerFactory factory = TransformerFactory.newInstance();
        try {
            factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_STYLESHEET, "");
            Transformer transformer = factory.newTransformer();
            transformer.setOutputProperty(OutputKeys.OMIT_XML_DECLARATION, "yes");
            return transformer;
        } catch (TransformerConfigurationException e) {
            throw new IllegalStateException("The JDK can't write XML", e);
        }
    }
}

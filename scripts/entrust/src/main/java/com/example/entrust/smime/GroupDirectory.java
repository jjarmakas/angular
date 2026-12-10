package com.example.entrust.smime;

import iaik.x509.X509Certificate;

import javax.naming.Context;
import javax.naming.NamingEnumeration;
import javax.naming.NamingException;
import javax.naming.directory.Attribute;
import javax.naming.directory.Attributes;
import javax.naming.directory.SearchControls;
import javax.naming.directory.SearchResult;
import javax.naming.ldap.InitialLdapContext;
import javax.naming.ldap.LdapContext;
import javax.naming.ldap.LdapName;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.Hashtable;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Expands an email group in the LDAP directory (recursively, including nested groups) and
 * fetches each member's email address and Entrust encryption certificate.
 *
 * Supports groupOfNames / groupOfUniqueNames (Entrust / OpenLDAP style) and Active Directory
 * groups ("member" attribute).
 */
public final class GroupDirectory implements AutoCloseable {

    private static final String CERT_ATTR = "userCertificate;binary";
    private static final String[] MEMBER_ATTRS = {"member", "uniqueMember"};
    private static final String[] ENTRY_ATTRS =
            {"objectClass", "mail", CERT_ATTR, "member", "uniqueMember"};
    private static final int MAX_NESTING_DEPTH = 10;

    private final LdapContext ctx;
    private final String searchBase;
    private final EntrustSession entrust;

    public GroupDirectory(String ldapUrl, String bindDn, char[] bindPassword,
                          String searchBase, EntrustSession entrust) throws NamingException {
        Hashtable<String, Object> env = new Hashtable<>();
        env.put(Context.INITIAL_CONTEXT_FACTORY, "com.sun.jndi.ldap.LdapCtxFactory");
        env.put(Context.PROVIDER_URL, ldapUrl);
        env.put("java.naming.ldap.attributes.binary", "userCertificate userCertificate;binary");
        env.put("com.sun.jndi.ldap.connect.timeout", "10000");
        env.put("com.sun.jndi.ldap.read.timeout", "30000");
        if (bindDn != null && !bindDn.isEmpty()) {
            env.put(Context.SECURITY_AUTHENTICATION, "simple");
            env.put(Context.SECURITY_PRINCIPAL, bindDn);
            env.put(Context.SECURITY_CREDENTIALS, new String(bindPassword));
        } else {
            env.put(Context.SECURITY_AUTHENTICATION, "none");
        }
        this.ctx = new InitialLdapContext(env, null);
        this.searchBase = searchBase;
        this.entrust = entrust;
    }

    /** Result of expanding a group: the usable recipients and the members that were rejected. */
    public static final class Resolution {
        public final List<Recipient> recipients = new ArrayList<>();
        public final Map<String, String> failures = new LinkedHashMap<>(); // DN -> reason
    }

    /** Finds the group entry by its email address (e.g. finance-team@example.com). */
    public String findGroupDn(String groupEmail) throws NamingException {
        String filter = "(&(|(objectClass=groupOfNames)(objectClass=groupOfUniqueNames)"
                + "(objectClass=group))(mail={0}))";
        SearchControls sc = new SearchControls();
        sc.setSearchScope(SearchControls.SUBTREE_SCOPE);
        sc.setReturningAttributes(new String[0]);
        sc.setCountLimit(2);

        NamingEnumeration<SearchResult> results =
                ctx.search(searchBase, filter, new Object[]{groupEmail}, sc);
        try {
            if (!results.hasMore()) {
                throw new NamingException("No group found with mail=" + groupEmail);
            }
            String dn = results.next().getNameInNamespace();
            if (results.hasMore()) {
                throw new NamingException("More than one group found with mail=" + groupEmail);
            }
            return dn;
        } finally {
            results.close();
        }
    }

    /** Expands the group and resolves an encryption certificate for every (nested) member. */
    public Resolution resolveMembers(String groupDn) throws NamingException {
        Resolution resolution = new Resolution();
        Set<String> visited = new HashSet<>();
        Set<String> seenEmails = new HashSet<>();
        expand(groupDn, 0, visited, seenEmails, resolution);
        return resolution;
    }

    private void expand(String groupDn, int depth, Set<String> visited, Set<String> seenEmails,
                        Resolution resolution) throws NamingException {
        if (depth > MAX_NESTING_DEPTH) {
            resolution.failures.put(groupDn, "Group nesting deeper than " + MAX_NESTING_DEPTH);
            return;
        }
        if (!visited.add(normalize(groupDn))) {
            return; // already processed (cycle or duplicate)
        }

        Attributes groupAttrs = ctx.getAttributes(new LdapName(groupDn), MEMBER_ATTRS);
        for (String memberDn : memberDns(groupAttrs)) {
            if (visited.contains(normalize(memberDn))) {
                continue;
            }
            Attributes entry;
            try {
                entry = ctx.getAttributes(new LdapName(memberDn), ENTRY_ATTRS);
            } catch (NamingException e) {
                resolution.failures.put(memberDn, "Directory lookup failed: " + e.getMessage());
                continue;
            }

            if (isGroup(entry)) {
                expand(memberDn, depth + 1, visited, seenEmails, resolution);
                continue;
            }
            visited.add(normalize(memberDn));

            String email = firstString(entry.get("mail"));
            if (email == null) {
                resolution.failures.put(memberDn, "No mail attribute");
                continue;
            }
            if (!seenEmails.add(email.toLowerCase(Locale.ROOT))) {
                continue; // same person reached through two groups
            }

            try {
                X509Certificate cert = selectEncryptionCertificate(entry.get(CERT_ATTR));
                resolution.recipients.add(new Recipient(memberDn, email, cert));
            } catch (Exception e) {
                resolution.failures.put(memberDn + " (" + email + ")", e.getMessage());
            }
        }
    }

    /**
     * Entrust users normally publish two certificates (dual key pair): a signing/verification
     * certificate and an encryption certificate. Pick the newest currently-valid certificate
     * that allows key encipherment and passes Entrust validation.
     */
    private X509Certificate selectEncryptionCertificate(Attribute certAttr) throws Exception {
        if (certAttr == null || certAttr.size() == 0) {
            throw new Exception("No certificate published in the directory");
        }
        X509Certificate best = null;
        Exception lastError = null;
        Date now = new Date();

        NamingEnumeration<?> values = certAttr.getAll();
        while (values.hasMore()) {
            Object value = values.next();
            if (!(value instanceof byte[])) {
                continue;
            }
            try {
                X509Certificate cert = new X509Certificate((byte[]) value);
                if (!allowsKeyEncipherment(cert)) {
                    continue;
                }
                cert.checkValidity(now);
                entrust.validate(cert); // chain + revocation check via Entrust
                if (best == null || cert.getNotAfter().after(best.getNotAfter())) {
                    best = cert;
                }
            } catch (Exception e) {
                lastError = e;
            }
        }
        if (best == null) {
            throw new Exception("No valid encryption certificate"
                    + (lastError != null ? ": " + lastError.getMessage() : ""));
        }
        return best;
    }

    private static boolean allowsKeyEncipherment(X509Certificate cert) {
        boolean[] keyUsage = cert.getKeyUsage(); // null = no restriction
        return keyUsage == null || (keyUsage.length > 2 && keyUsage[2]);
    }

    private static List<String> memberDns(Attributes attrs) throws NamingException {
        List<String> dns = new ArrayList<>();
        for (String name : MEMBER_ATTRS) {
            Attribute attr = attrs.get(name);
            if (attr == null) {
                continue;
            }
            NamingEnumeration<?> values = attr.getAll();
            while (values.hasMore()) {
                String dn = values.next().toString();
                // uniqueMember may carry an optional "#'0101'B" UID suffix
                int hash = dn.lastIndexOf("#'");
                if (name.equals("uniqueMember") && hash > 0) {
                    dn = dn.substring(0, hash);
                }
                dns.add(dn);
            }
        }
        return dns;
    }

    private static boolean isGroup(Attributes entry) throws NamingException {
        Attribute oc = entry.get("objectClass");
        if (oc == null) {
            return false;
        }
        NamingEnumeration<?> values = oc.getAll();
        while (values.hasMore()) {
            String v = values.next().toString().toLowerCase(Locale.ROOT);
            if (v.equals("groupofnames") || v.equals("groupofuniquenames") || v.equals("group")) {
                return true;
            }
        }
        return false;
    }

    private static String firstString(Attribute attr) throws NamingException {
        return attr == null || attr.size() == 0 ? null : attr.get(0).toString().trim();
    }

    private static String normalize(String dn) {
        try {
            return new LdapName(dn).toString().toLowerCase(Locale.ROOT).replace(" ", "");
        } catch (NamingException e) {
            return dn.toLowerCase(Locale.ROOT);
        }
    }

    @Override
    public void close() {
        try {
            ctx.close();
        } catch (NamingException ignored) {
            // ignore
        }
    }
}

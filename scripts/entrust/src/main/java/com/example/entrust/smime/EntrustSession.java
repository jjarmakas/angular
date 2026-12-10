package com.example.entrust.smime;

import com.entrust.toolkit.User;
import com.entrust.toolkit.credentials.CredentialReader;
import com.entrust.toolkit.credentials.FilenameProfileReader;
import com.entrust.toolkit.security.provider.Initializer;
import com.entrust.toolkit.util.SecureStringBuffer;
import com.entrust.toolkit.x509.directory.JNDIDirectory;
import iaik.x509.X509Certificate;

import java.util.Arrays;

/**
 * Wraps a logged-in Entrust {@link User}: the sender's digital ID (.epf profile) plus the
 * connection to the Entrust directory that is used for chain building and CRL checking.
 */
public final class EntrustSession implements AutoCloseable {

    private final User user;

    private EntrustSession(User user) {
        this.user = user;
    }

    /**
     * Logs in to an Entrust desktop profile (.epf).
     *
     * @param epfPath  path to the sender's Entrust profile
     * @param password profile password; the array is wiped after use
     * @param ldapHost Entrust directory host (used for certificate validation / CRLs)
     * @param ldapPort Entrust directory port (usually 389)
     */
    public static EntrustSession login(String epfPath, char[] password, String ldapHost, int ldapPort)
            throws Exception {
        // Register the Entrust/IAIK JCE providers that the S/MIME classes rely on.
        Initializer.getInstance().setProviders(Initializer.MODE_NORMAL);

        User user = new User();
        JNDIDirectory directory = new JNDIDirectory(ldapHost, ldapPort);
        user.setConnections(directory, null); // no Security Manager (CMP) connection needed

        CredentialReader reader = new FilenameProfileReader(epfPath);
        StringBuffer pwBuffer = new StringBuffer().append(password);
        try {
            user.login(reader, new SecureStringBuffer(pwBuffer));
        } finally {
            Arrays.fill(password, '\0');
            pwBuffer.setLength(0);
        }
        return new EntrustSession(user);
    }

    /** The sender's own encryption certificate, so the sender can read their Sent copy. */
    public X509Certificate getOwnEncryptionCertificate() {
        return user.getEncryptionCertificate();
    }

    /**
     * Validates a recipient certificate against the sender's Entrust trust anchors:
     * chain building, signature check, validity period and revocation (CRL) status.
     *
     * @throws Exception if the certificate is not trusted, expired or revoked
     */
    public void validate(X509Certificate certificate) throws Exception {
        user.validate(certificate);
    }

    @Override
    public void close() {
        try {
            user.logout();
        } catch (Exception ignored) {
            // nothing useful to do on logout failure
        }
    }
}

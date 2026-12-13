# Runs inside an operator-owned Mastodon container. FEDIFOLLOW_INPUT arrives
# through stdin, not process arguments or an on-disk plaintext credential file.
$stdout.sync = true
application = Doorkeeper::Application.find_by!(uid: FEDIFOLLOW_INPUT.fetch('client_id'))
scopes = FEDIFOLLOW_INPUT.fetch('scopes')
raise 'Application lacks required scopes' unless scopes.split.all? { |scope| application.scopes.include?(scope) }

FEDIFOLLOW_INPUT.fetch('accounts').each do |item|
  begin
    result = ApplicationRecord.transaction do
      account = Account.find_local(item.fetch('username'))
      created = account.nil?
      if account
        user = account.user
        unless user && user.created_by_application_id == application.id && user.email.casecmp?(item.fetch('email'))
          raise 'Existing account does not belong to this provisioning batch'
        end
      else
        account = Account.new(
          username: item.fetch('username'), bot: true,
          note: "Automated account managed by this server's operator."
        )
        user = User.new(
          email: item.fetch('email'), password: item.fetch('password'),
          password_confirmation: item.fetch('password'), agreement: true,
          locale: 'en', role_id: nil, confirmed_at: Time.now.utc,
          created_by_application: application, bypass_registration_checks: true
        )
        user.account = account
        user.save!
        # Match tootctl's confirmed-account initialization and its callbacks.
        user.confirmed_at = nil
        user.mark_email_as_confirmed!
      end
      user.mark_email_as_confirmed! unless user.confirmed?
      user.approve! unless user.approved?
      token = Doorkeeper::AccessToken.create!(
        application: application, resource_owner_id: user.id, scopes: scopes,
        expires_in: Doorkeeper.configuration.access_token_expires_in,
        use_refresh_token: Doorkeeper.configuration.refresh_token_enabled?
      )
      response = Doorkeeper::OAuth::TokenResponse.new(token).body.with_indifferent_access
      {
        registry_id: item.fetch('registry_id'), username: account.username,
        email: user.email, created: created, confirmed: user.confirmed?,
        approved: user.approved?, access_token: response.fetch(:access_token)
      }
    end
    puts 'FEDIFOLLOW_RESULT ' + result.to_json
  rescue => error
    puts 'FEDIFOLLOW_RESULT ' + {
      registry_id: item.fetch('registry_id'), error_class: error.class.name
    }.to_json
  end
end
